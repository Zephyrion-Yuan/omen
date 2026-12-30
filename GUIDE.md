# Omen 完整使用与运维手册（GUIDE）

本手册面向 **Omen 3.x** 的日常使用者、团队维护者与高级运维人员，涵盖从零部署、**Linux / macOS 原生运行与远程 SSH 接入**、模型路由、账号安全、多写手并行合入到故障恢复的全部操作细节。

> 想先快速了解核心能力与实测性能，请先阅读 [README.md](./README.md)；想查阅底层架构改造与百路验收原始数据，请查看 [AUDIT.md](./AUDIT.md)。

**3.1 快速入口**　[动态内存预算](#adaptive-memory) · [并发 I/O 基准](#io-bench) · [角色速查](#roles) · [升级与回滚](#16-无缝升级与现有机器迁移)

## 目录

1. [安装与部署](#1-安装与部署)
2. [模型发现、逻辑池与智能路由](#2-模型发现逻辑池与智能路由)
3. [认证管理、账号隔离与代理配置](#3-认证管理账号隔离与代理配置)
4. [仓库授权与自动授权](#4-仓库授权与自动授权)
5. [五大 MCP 工具与工作流实战](#5-五大-mcp-工具与工作流实战)
6. [多写手并行开发、自动验证与安全合入](#6-多写手并行开发自动验证与安全合入)
7. [并发控制、内存准入、配额与费用预算](#7-并发控制内存准入配额与费用预算)
8. [可观测性、垃圾回收与故障恢复](#8-可观测性垃圾回收与故障恢复)
9. [开发构建与全套自动化验收](#9-开发构建与全套自动化验收)

---

## 1. 安装与部署

### 1.1 Linux 主机标准部署（`systemd` 用户服务）

系统要求：
- Linux（内核支持 unprivileged user namespaces / `bubblewrap`、`cgroup v2`）
- Node.js `22.13+`（22.x）或 `23.5+` / `24.x` / `25.x` / `26.x`（Node 路径取自 `process.execPath`）
- 必需系统命令：`bwrap`、`flock`、`git`、`diff`、`systemd-run`
- 底层引擎按需安装：`codex`、`opencode`、`agy`、`gemini-run-mcp`
- **Gemini Web** 的 Node 可通过 `OMEN_GEMINI_NODE` 指定或从 `PATH` 选择。新版 `gemini-run-mcp` 检查代理 API 是否存在，要求满足包的 `engines.node`（当前为 `>=24.14.0`）并支持 `NODE_USE_ENV_PROXY=1`，包括 Node 25.0–25.4。直接调用 `http.setGlobalProxyFromEnv` 的旧版仍需该 API。Omen 主进程与其他引擎可继续使用 Node 22。

```bash
# 推荐：直接通过 npm 全局安装
npm install -g omen-mcp

# 或从源码构建并软链到 ~/.local/bin
git clone https://github.com/Zephyrion-Yuan/omen.git
cd omen
npm ci --ignore-scripts
npm run build
mkdir -p ~/.local/bin
ln -sf "$PWD/dist/cli.js" ~/.local/bin/omen
ln -sf "$PWD/dist/daemon.js" ~/.local/bin/omend
ln -sf "$PWD/dist/mcp.js" ~/.local/bin/omen-mcp

# 发现本机模型并注册、启用 systemd 用户服务 omend.service
omen init
omen doctor
```

关键目录与文件（全部与代码仓解耦，绝不提交进 Git）：
- **用户配置**：`${XDG_CONFIG_HOME:-~/.config}/omen/models.jsonc`（以及 `proxy.env`，权限 `0600`）
- **运行状态与数据库**：`${XDG_STATE_HOME:-~/.local/state}/omen/`（含 `omen.db`、`omend.sock`、`admin.sock`、`accounts/`、`runs/`）
- **同一用户、同一个状态目录只能运行一个 `omend` 实例**。升级或更换安装目录前请确认无在途任务，随后在新位置执行 `omen init --offline --preserve-proxy`（保留既有 `proxy.env`）并重启服务：

```bash
omen init --offline --preserve-proxy && systemctl --user restart omend.service
```

> 若希望仅在前台调试、不安装 systemd 服务，可执行：`omen init --offline --no-service && omend`。

### 1.2 无 systemd 的 Linux 容器部署

在没有 `systemd` 的容器环境中，可显式启用进程组监管模式：

```bash
OMEN_SUPERVISION=process omend
```

注意事项：
- 容器仍需允许 `bwrap` 创建用户与挂载命名空间；否则无法本地执行沙箱任务。
- 进程组模式无法像 `cgroup v2` 一样对主动脱离进程组的后代实施硬内存限制，高敏 Writer 仍推荐使用带 `systemd` + `cgroup v2` 的宿主机。

### 1.3 macOS 原生部署（Apple Seatbelt + `launchd`）

Omen 3.1 原生支持 macOS（Apple Silicon & Intel），使用 macOS 内置 **Apple Seatbelt（`sandbox-exec`）** 实现与 Linux `bwrap --unshare-all` 对等的内核级读写隔离、`$HOME` 读保护与单端口本地回环网络隔离，并通过 `~/Library/LaunchAgents/io.omen.omend.plist` 托管后台守护进程。

系统要求：
- macOS（自带 `/usr/bin/sandbox-exec`、`/usr/bin/python3`、`/usr/sbin/lsof`、`/usr/bin/vm_stat`、`launchctl`）
- Node.js `22.13+`（22.x）或 `23.5+` / `24.x` / `25.x` / `26.x`（例如 Homebrew `brew install node`）
- 底层引擎按需安装：`codex`、`opencode`、`agy`、`gemini-run-mcp`（Gemini 的 Node 版本及代理要求同 1.1 节）

```bash
# 推荐：直接通过 npm 全局安装
npm install -g omen-mcp

# 或从源码构建并软链到 ~/.local/bin
git clone https://github.com/Zephyrion-Yuan/omen.git ~/.local/lib/omen
cd ~/.local/lib/omen
npm ci --ignore-scripts
npm run build
mkdir -p ~/.local/bin
ln -sf "$PWD/dist/cli.js" ~/.local/bin/omen
ln -sf "$PWD/dist/daemon.js" ~/.local/bin/omend
ln -sf "$PWD/dist/mcp.js" ~/.local/bin/omen-mcp

# 发现模型并注册 LaunchAgent（io.omen.omend），自动通过 launchctl print 校验注册成功
omen init
omen doctor
```

macOS 原生机制说明：
- **内核隔离**：Reader / Writer / Verifier 全部运行在 Omen 外层 Seatbelt 内核沙箱内（`(deny file-write*)`、`(deny file-read* (subpath "$HOME"))` + 显式项目/单文件工具白名单、`(deny network*)` + 仅放行 `EgressProxy` 与显式本地回环 Provider 的单端口监听），并自动避开 macOS 不允许嵌套 Seatbelt 的内核限制。
- **并发读视图与依赖安全**：共享已完成写手工作区的多个并发 Reader 各自拥有基于 APFS CoW（`COPYFILE_FICLONE`）的私有读视图，保证 `rg --files`、Node 包解析与 `git diff`/`git status`（含精确 `core.excludesFile` 匹配）零冲突、零篡改。
- **长路径 Socket 兼容**：若自定义 `XDG_STATE_HOME` 过长导致超出 macOS 103 字节 `sun_path` 上限，Omen 会自动将 Unix Socket 放到确定性且校验属主/`0700` 权限的 `/private/tmp/om-<uid>-<hash>` 短目录（默认 `~/.local/state/omen` 直接原地存放，无须额外目录）。
- **服务重启与升级**：更新代码构建完成后重新执行 `omen init --offline` 即可平滑 `bootout` + `bootstrap` 重启 `io.omen.omend`（若在无 GUI 登录会话的纯 SSH 会话下，可加 `--no-service` 前台或后台启动 `omend`）。

### 1.4 远程 SSH 接入模式（可选）

如果你希望在笔记本或受限容器中只做轻客户端，把所有多路计算卸载到远端 Linux/macOS 执行机，可通过 **SSH Unix Socket 转发**无感接入：

1. **在客户端仅构建 CLI/MCP 入口（无需启动本地 `omend`）**：

```bash
git clone https://github.com/Zephyrion-Yuan/omen.git ~/.local/lib/omen
cd ~/.local/lib/omen
npm ci --ignore-scripts
npm run build
mkdir -p ~/.local/bin
ln -sf "$PWD/dist/cli.js" ~/.local/bin/omen
ln -sf "$PWD/dist/mcp.js" ~/.local/bin/omen-mcp
```

2. **创建本地私有目录并转发远端执行机的普通 `omend.sock`**：

```bash
mkdir -p -m 700 ~/.local/state/omen
rm -f ~/.local/state/omen/omend.sock
ssh -NT -o ExitOnForwardFailure=yes -o ServerAliveInterval=30 \
  -L "$HOME/.local/state/omen/omend.sock:/home/<remote-user>/.local/state/omen/omend.sock" \
  <remote-host>
```

> **安全红线**：**只转发普通 `omend.sock`，绝不要转发 `admin.sock`**！服务端按监听入口区分管理权限，所有模型启停、仓库授权等管理操作都在远端执行机本地完成。

3. **在客户端 MCP 配置中指定 `OMEN_SOCKET`**：

```json
{
  "mcpServers": {
    "omen": {
      "command": "/Users/<user>/.local/bin/omen-mcp",
      "args": [],
      "env": {
        "OMEN_SOCKET": "/Users/<user>/.local/state/omen/omend.sock"
      }
    }
  }
}
```

4. **使用说明**：
   - CLI 与 MCP 的 `run`、`wait`、`read`、`roster`、`control` 均原生支持 `OMEN_SOCKET`；
   - 转发模式下客户端不会发送本机 `cwd`，传入的 `repo` 路径或 ID、工具链、认证凭据和代码执行均以 **远端执行机** 为准。

### 1.5 MCP 客户端接入与技能安装

标准本地 MCP 配置（stdio 模式，需使用绝对路径）：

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

- MCP 进程只是轻量级请求转发层，客户端断开连接**不会**中止已提交的后台任务；
- MCP 客户端、CLI 与守护进程必须使用一致的 `XDG_CONFIG_HOME` / `XDG_STATE_HOME`；
- 仓库自带 `squad-omen`、`swarm-omen`、`roster-omen`、`pinitial` 四个 `SKILL.md`，可按需软链到各 Agent 的全局技能目录（如 `~/.gemini/skills/`、`~/.codex/skills/`、`~/.claude/skills/`、`~/.config/opencode/skills/`），指导主 Agent 始终通过 Omen 派发多模型任务而非直接裸调子 CLI。

### 1.6 无缝升级与现有机器迁移

Omen 的程序文件与核心用户数据**解耦存放**：
- 用户配置：`models.jsonc` 保存在 `${XDG_CONFIG_HOME:-~/.config}/omen/`（注意：Linux 下执行 `omen init` 会根据当前 shell 环境变量重新生成同目录的 `proxy.env`）
- 历史数据库、Socket 与沙箱凭据保存在 `${XDG_STATE_HOME:-~/.local/state}/omen/`（`omen.db`、`accounts/`、`runs/`）

操作时请始终遵守两条原则：**先用 `omen ps` 确认无活跃在途任务，再重启后台守护进程 `omend`；跨版本升级前使用 SQLite `VACUUM INTO` 生成包含全部 WAL 事务的完整备份**（`omen.db` 运行在 WAL 模式，单纯 `cp omen.db` 在未强制 checkpoint 时会遗漏仍在 `omen.db-wal` 中已提交的事务；详见 [8.4 数据库升级](#84-数据库升级与常见报错速查)）。

#### A. 已通过 npm 安装的日常无缝升级

```bash
# 1. 确认当前没有正在执行的后台 Agent（active: 0）
omen ps

# 2. 校验源库存在且包含完整 Omen 表结构后，使用 node:sqlite 执行 VACUUM INTO（原子包含全部 WAL 事务，兼容 XDG_STATE_HOME）
#    仅当输出 "Backup OK" 时再继续执行下一步升级！
CONF_DIR="${XDG_CONFIG_HOME:-$HOME/.config}/omen"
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

确认上方输出 `Backup OK` 后，更新全局包：
```bash
# 若改用 GitHub Releases 下载的 tarball（npm install -g ./omen-mcp-X.Y.Z.tgz），
# 仍需可访问 npm registry 或已具备完整依赖缓存以解析 package.json 中的 4 个运行期依赖。
npm install -g omen-mcp@latest
```

**第 4 步：按操作系统刷新并重启后台守护进程**
- **Linux（systemd）**：加上 `--preserve-proxy` 可原样保留既有 `$CONF_DIR/proxy.env` 不被当前 shell 覆盖（若尚未存在则会正常创建），随后显式 `restart` 切换到新进程：
  ```bash
  omen init --offline --preserve-proxy && systemctl --user restart omend.service
  ```
  > 若你正是要按当前 shell 新导出的代理变量刷新 `proxy.env`，去掉 `--preserve-proxy` 即可：`omen init --offline && systemctl --user restart omend.service`。
- **macOS（launchd）**：`omen init --offline` 内部已自动执行 `launchctl bootout` + 等待退出 + `bootstrap` 重载，直接运行：
  ```bash
  omen init --offline
  ```

**第 5 步：验证 CLI 与运行中的守护进程版本一致**
```bash
omen doctor   # 确认输出的 version 与 daemonVersion 一致，且 service 为 "connected"
omen ps -a -n 5
```

> **提示**：已经打开的 MCP 客户端会话（Agy / Codex / Claude Code / OpenCode）内的旧 `omen-mcp` 子进程仍保留启动时加载的旧代码；重连或新开会话后即可自动切换到新版 `omen-mcp` 入口。

#### B. 现有机器从源码目录迁移至 npm 全局包（配置与凭据无损保留）

如果你此前是把源码放在 `~/.local/lib/omen-core/3.0.1/` 或 `~/.local/lib/omen/`，并通过 `~/.local/bin/{omen,omend,omen-mcp}` 软链运行，请按以下步骤安全迁移（特别兼容 `npm prefix -g` 本身就是 `~/.local` 的环境）：

```bash
# 1. 确认无活跃任务、用 VACUUM INTO 备份数据库，并核对旧源码路径与当前软链目标
omen ps
CONF_DIR="${XDG_CONFIG_HOME:-$HOME/.config}/omen"
STATE_DIR="${XDG_STATE_HOME:-$HOME/.local/state}/omen"
OLD_OMEN_DIR="$HOME/.local/lib/omen"   # 按本机实际旧目录修改，例如 "$HOME/.local/lib/omen-core/3.0.1"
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
npm prefix -g
ls -l "$HOME/.local/bin/omen" "$HOME/.local/bin/omend" "$HOME/.local/bin/omen-mcp" 2>/dev/null || true
```

确认上方输出 `Backup OK` 后，安全移除指向旧源码目录的软链并安装全局包（若 `npm install -g` 因网络或源站故障失败，会自动恢复原有软链，不会让本机丢失 CLI 入口）：
```bash
# 2. 先强校验 OLD_OMEN_DIR 为已存在的非根目录，移除指向该目录的旧软链并立刻安装全局 npm 包；
#    若 npm install -g 失败则自动恢复原软链！
node -e '
  const fs = require("node:fs"), path = require("node:path");
  const { execFileSync } = require("node:child_process");
  const oldArg = process.argv[1];
  const binDir = path.join(process.env.HOME, ".local", "bin");
  if (!oldArg || !fs.existsSync(oldArg) || !fs.statSync(oldArg).isDirectory()) {
    throw new Error("Invalid OLD_OMEN_DIR: " + oldArg);
  }
  const oldReal = fs.realpathSync.native(oldArg);
  if (oldReal === "/") throw new Error("Refusing root directory");
  const binReal = fs.existsSync(binDir) ? fs.realpathSync.native(binDir) : binDir;
  const isUnder = (p, base) => p === base || p.startsWith(base + path.sep);
  const removed = [];
  try {
    const candidates = [];
    for (const b of ["omen", "omend", "omen-mcp"]) {
      const linkPath = path.join(binDir, b);
      let st;
      try { st = fs.lstatSync(linkPath); } catch (e) {
        if (e?.code === "ENOENT") continue;
        throw e;
      }
      if (!st.isSymbolicLink()) continue;
      const rawTarget = fs.readlinkSync(linkPath);
      let resolved;
      let isDangling = false;
      try {
        resolved = fs.realpathSync.native(linkPath);
      } catch (e) {
        if (e?.code !== "ENOENT" && e?.code !== "ENOTDIR") throw e;
        isDangling = true;
        resolved = path.resolve(binReal, rawTarget);
      }
      const oldLex = path.resolve(oldArg);
      const match = isDangling
        ? (isUnder(resolved, oldReal) || isUnder(resolved, oldLex))
        : isUnder(resolved, oldReal);
      if (match) candidates.push({ linkPath, rawTarget });
    }
    for (const item of candidates) {
      fs.unlinkSync(item.linkPath);
      removed.push(item);
      console.log("Removed old symlink:", item.linkPath, "->", item.rawTarget);
    }
    execFileSync("npm", ["install", "-g", "omen-mcp"], { stdio: "inherit" });
  } catch (err) {
    for (const { linkPath, rawTarget } of removed) {
      try {
        fs.lstatSync(linkPath);
        console.error("Skipped restoring symlink (path already occupied):", linkPath);
      } catch (statErr) {
        if (statErr?.code === "ENOENT") {
          try {
            fs.symlinkSync(rawTarget, linkPath);
            console.error("Restored symlink:", linkPath, "->", rawTarget);
          } catch (symErr) {
            console.error("Failed to restore symlink:", linkPath, symErr.message);
          }
        } else {
          console.error("Could not inspect symlink path during restore:", linkPath, statErr.message);
        }
      }
    }
    throw err;
  }
' "$OLD_OMEN_DIR" && hash -r && which -a omen omend omen-mcp && omen --version
```

随后按 **第 4 步（Linux `omen init --offline --preserve-proxy && systemctl --user restart omend.service` / macOS `omen init --offline`）** 切到新守护进程，并验证：

```bash
omen doctor   # 确认 version 与 daemonVersion 一致且 service 为 "connected"
omen models table
omen auth status
```

**第 5 步：更新 MCP 客户端与清理旧源码目录前的三项必查**
1. 若各 MCP 客户端配置此前写死了旧源码 `dist/mcp.js` 或已移除的 `~/.local/bin/omen-mcp`，更新为 `which omen-mcp` 输出的新路径。
2. 全面检查 `$STATE_DIR`、`$CONF_DIR`、新安装的 npm 全局包目录（`$(npm root -g)/omen-mcp`）、`repos[*].path`、`repos[*].toolDirs` 以及 `autoGrant.roots` 是否落在 `$OLD_OMEN_DIR` 内（避免误删自定义状态/配置目录或新安装的全局包，也避免删除后导致 `registry.ts` 校验失败）：
   ```bash
   NPM_ROOT="$(npm root -g)" &&
     test -n "$NPM_ROOT" &&
     test -d "$NPM_ROOT/omen-mcp" &&
     omen models show | node -e '
       const fs = require("node:fs"), path = require("node:path");
       const [oldArg, confDir, stateDir, npmPkgDir] = process.argv.slice(1);
       if (!npmPkgDir || !fs.existsSync(npmPkgDir) || !fs.statSync(npmPkgDir).isDirectory()) {
         throw new Error("Unable to locate installed global omen-mcp package: " + npmPkgDir);
       }
       const oldReal = fs.realpathSync.native(oldArg);
       const isUnder = (p, base) => p === base || p.startsWith(base + path.sep);
       const canon = (p) => { try { return fs.realpathSync.native(p); } catch { return path.resolve(p); } };
       const hits = [];
       for (const [label, dir] of [
         ["XDG_CONFIG_HOME/omen", confDir],
         ["XDG_STATE_HOME/omen", stateDir],
         ["npm global omen-mcp", npmPkgDir],
       ]) {
         if (dir && isUnder(canon(dir), oldReal)) hits.push(`${label} (${dir})`);
       }
       const cfg = JSON.parse(fs.readFileSync(0, "utf8"));
       for (const [k, r] of Object.entries(cfg.repos || {})) {
         if (r?.path && isUnder(canon(r.path), oldReal)) hits.push(`repos.${k}.path (${r.path})`);
         for (const td of r?.toolDirs || []) {
           if (td && isUnder(canon(td), oldReal)) hits.push(`repos.${k}.toolDirs (${td})`);
         }
       }
       for (const rt of cfg.autoGrant?.roots || []) {
         if (rt && isUnder(canon(rt), oldReal)) hits.push(`autoGrant.roots (${rt})`);
       }
       if (hits.length) {
         console.error("ACTION REQUIRED: migrate or remove these references before deleting old checkout:\n - " + hits.join("\n - "));
         process.exit(2);
       }
       console.log("OK: no state/config/npm-package/repo/toolDir/autoGrant references inside old checkout");
     ' "$OLD_OMEN_DIR" "$CONF_DIR" "$STATE_DIR" "$NPM_ROOT/omen-mcp"
   ```
3. 将指向 `$OLD_OMEN_DIR` 的全局 `SKILL.md` 软链（如 `~/.gemini/skills/`、`~/.codex/skills/`、`~/.claude/skills/`、`~/.config/opencode/skills/`）改链到新包目录 `$(npm root -g)/omen-mcp/<skill>/SKILL.md`。

全部确认无误后，再清理旧源码目录（`rm -rf "$OLD_OMEN_DIR"`）。

#### C. 版本回滚与数据库兼容性说明

- **同 Schema 版本内回滚**（例如均使用 SQLite Schema v17 的 `3.0.x` 小版本之间）可直接切换：
  ```bash
  omen ps                                # 确认无活跃任务
  npm install -g omen-mcp@<旧版本号>      # 例如 omen-mcp@3.0.1
  ```
  安装成功后按平台重启守护进程并验证：
  - Linux：
    ```bash
    omen init --offline --preserve-proxy && systemctl --user restart omend.service && omen doctor
    ```
  - macOS：
    ```bash
    omen init --offline && omen doctor
    ```
- **跨 Schema 升级后的回滚**：如果未来新版升级了 SQLite `user_version` Schema，旧版二进制会显式拒绝打开更新后的 `omen.db`（fail-closed）。此时需严格按顺序执行：
  1. 先停止当前 `omend` 并确认进程已退出：
     - Linux：`systemctl --user stop omend.service`
     - macOS：`launchctl bootout "gui/$(id -u)/io.omen.omend"` 后等待 `launchctl print "gui/$(id -u)/io.omen.omend"` 返回退出
  2. 安装目标旧版并确认 CLI 已切换成功（若安装失败，严禁执行下一步数据库替换！）：
     ```bash
     npm install -g omen-mcp@<旧版本号> && omen --version
     ```
  3. 校验 `$BAK` 确为有效且与目标旧版兼容的 Omen 数据库；若现网 `omen.db` 存在则先用 `VACUUM INTO` 生成单文件快照 `$PRE_BAK`（若无 `omen.db` 但存在孤立 `-wal`/`-shm` 则先移入留存目录而非盲删），确认保全完成后再原子替换 `omen.db`：
     ```bash
     STATE_DIR="${XDG_STATE_HOME:-$HOME/.local/state}/omen"
     BAK="$STATE_DIR/omen.db.bak.<时间戳>"   # 替换为升级前 VACUUM INTO 生成的实际备份文件
     TS="$(date +%Y%m%d-%H%M%S)"
     PRE_BAK="$STATE_DIR/omen.db.pre-rollback.$TS"
     ORPHAN_DIR="$STATE_DIR/omen.db.orphan-wal.$TS"
     TMP_DB="$STATE_DIR/omen.db.restore.tmp"
     # 校验目标备份包含 Omen 核心表结构，且其 user_version <= 目标旧版支持的最高 Schema 版本（3.0.x 为 17）
     TARGET_MAX_SCHEMA=17
     node -e '
       const fs = require("node:fs"), path = require("node:path");
       const { DatabaseSync } = require("node:sqlite");
       const [bak, live, preBak, orphanDir, maxSchema] = process.argv.slice(1);
       if (!bak || !fs.existsSync(bak)) throw new Error("Missing backup: " + bak);
       const bdb = new DatabaseSync(bak);
       const uv = bdb.prepare("PRAGMA user_version").get().user_version;
       const tables = bdb.prepare("SELECT count(*) AS n FROM sqlite_master WHERE type=\x27table\x27 AND name IN (\x27runs\x27,\x27tasks\x27,\x27events\x27,\x27attempts\x27)").get().n;
       bdb.close();
       if (!uv || uv <= 0 || uv > Number(maxSchema) || tables !== 4) {
         throw new Error(`Backup DB incompatible with target version (user_version=${uv}, max=${maxSchema}, tables=${tables})`);
       }
       if (fs.existsSync(live)) {
         const ldb = new DatabaseSync(live);
         ldb.exec("PRAGMA busy_timeout=5000");
         ldb.exec("VACUUM INTO \x27" + preBak.replaceAll("\x27", "\x27\x27") + "\x27");
         ldb.close();
         if (!fs.statSync(preBak).size) throw new Error("Empty pre-rollback snapshot: " + preBak);
         console.log("Pre-rollback snapshot saved:", preBak);
       } else {
         const sidecars = [live + "-wal", live + "-shm"].filter((p) => fs.existsSync(p));
         if (sidecars.length) {
           fs.mkdirSync(orphanDir, { recursive: true });
           for (const sc of sidecars) fs.renameSync(sc, path.join(orphanDir, path.basename(sc)));
           console.log("Preserved orphan WAL/SHM files in:", orphanDir);
         } else {
           console.log("No prior omen.db found; proceeding to restore.");
         }
       }
     ' "$BAK" "$STATE_DIR/omen.db" "$PRE_BAK" "$ORPHAN_DIR" "$TARGET_MAX_SCHEMA" &&
       cp -p "$BAK" "$TMP_DB" && test -s "$TMP_DB" &&
       rm -f "$STATE_DIR/omen.db-wal" "$STATE_DIR/omen.db-shm" &&
       mv -f "$TMP_DB" "$STATE_DIR/omen.db" &&
       echo "Restored OK"
     ```
  4. 启动旧版守护进程并核对 `omen doctor`：
     - Linux：`omen init --offline --preserve-proxy && systemctl --user restart omend.service && omen doctor`
     - macOS：`omen init --offline && omen doctor`

### 1.7 开源发版流程（npm + GitHub Release）

仓库已内置 [.github/workflows/release.yml](./.github/workflows/release.yml) 自动化发版流水线：

#### A. 配置 npm 发包凭证（`NPM_TOKEN`）

> **注意**：npm 已淘汰早期的 Classic "Automation" Token，目前首次发包请使用 **Granular Access Token（细粒度访问令牌，最长有效期 90 天）**；首版成功发布后，推荐在包设置页进一步升级为免存长期 Token、永不过期的 **Trusted Publishing（OIDC）**。

1. 登录 [https://www.npmjs.com](https://www.npmjs.com/)（建议已开启账号 2FA）。
2. 点击右上角头像 → **Access Tokens** → **Generate New Token** → **Granular Access Token**，按以下选项填写：
   - **Token name**：例如 `github-actions-omen-mcp`
   - **Expiration**：选 **90 days**（写权限细粒度令牌最长 90 天）
   - **Allowed IP ranges**：留空（GitHub Actions Runner IP 会变动）
   - **Packages and scopes**：Permissions 选 **Read and write**；首次发包前因 `omen-mcp` 尚未创建，范围需选 **All packages**（首版发布后可替换为仅限 `omen-mcp` 单包的 Token 或切换 OIDC）
   - **Bypass two-factor authentication (2FA)**（若界面提供该勾选框）：**勾选**，以允许 GitHub Actions 无人值守 `npm publish`
   - **Organizations**：保持 `No access`
3. 点击 **Generate Token**，**立即复制**以 `npm_` 开头的完整令牌（关闭页面后无法再次查看；切勿提交进代码或粘贴到公共日志，若泄露请立刻在 Access Tokens 页面点 **Revoke**）。
4. 打开 GitHub 仓库 **Settings → Secrets and variables → Actions** → **New repository secret**：
   - **Name**：`NPM_TOKEN`
   - **Secret**：粘贴刚才复制的 `npm_...` 整串令牌并保存。

> **首版发布后的免 Token 升级路线（Trusted Publishing / OIDC）**：`omen-mcp` 首版发布到 npm 后，可在 `https://www.npmjs.com/package/omen-mcp/access` → **Trusted Publishing** 绑定仓库 `Zephyrion-Yuan/omen` 与工作流 `release.yml`，并将发版 Workflow 升级到 Node 24 / npm 11.5+ 的 OIDC 无 Token 模式，之后即可删除 `NPM_TOKEN` 彻底免轮换。

#### B. 触发发版与 Dry-Run 演练

1. 如需首次发包（沿用当前 `package.json` 版本号如 `3.1.0`），先可在 GitHub Actions 页面手动点一次 **Run workflow** 执行纯 Dry-Run 校验，确认全绿后直接打附注 Tag 推送：
   ```bash
   VER="$(node -p 'require("./package.json").version')"
   git tag -a "v${VER}" -m "Release v${VER}"
   git push origin "v${VER}"
   ```
2. 后续迭代发版：本地更新版本号、同步技能文档并核验打包白名单：
   ```bash
   npm version patch --no-git-tag-version   # 或 minor / major（同步更新 package.json 与 package-lock.json）
   npm run sync:skills                      # 同步更新生成的 SKILL.md 标题版本与工具 schema
   npm pack --dry-run                       # 发包前本地核验打包白名单
   VER="$(node -p 'require("./package.json").version')"
   git add package.json package-lock.json squad-omen/SKILL.md swarm-omen/SKILL.md roster-omen/SKILL.md
   git commit -m "chore(release): v${VER}"
   git tag -a "v${VER}" -m "Release v${VER}"
   git push origin main "v${VER}"
   ```
3. 推送 `v*` 附注 Tag 后，Workflow 自动执行两阶段流水线：
   - **`verify` 阶段（`ubuntu-latest` + `macos-latest`，只读 `contents: read`）**：校验 npm 发布用 SemVer 规范（严格 SemVer 2.0.0 子集，禁止 npm 不允许的 `+build` 元数据且主/次/修订号不超过 `Number.MAX_SAFE_INTEGER`）与锁文件一致性、密钥/宿主路径防泄密检查、`npm ci --ignore-scripts`、类型检查与构建（生成 `dist/version.json`）、`SKILL.md` 一致性校验、跨平台单测（含 macOS Apple Seatbelt 实测），以及**双平台 `npm pack` + 隔离安装 `omen --version` 冒烟校验**。
   - **`publish` 阶段**核验同一份安装包及校验值，按票据顺序发布 GitHub Release。有对应的 `releases/vX.Y.Z.md` 时使用手写说明。随后尝试 npm 发布并更新分发标签。缺少 `NPM_TOKEN` 时保留 GitHub 产物，补齐凭证后可重跑失败的发布任务。
4. 也可以在 GitHub Actions 页面手动触发 `workflow_dispatch` 执行纯 Dry-Run 演练（全程仅使用 `contents: read` 权限，不发布 npm、不创建 Release，仅上传可下载校验的 tarball 构建产物）。

---

## 2. 模型发现、逻辑池与智能路由

### 2.1 模型发现与日常维护命令

```bash
omen models sync      # 发现 Codex / OpenCode / Agy / Gemini Web 模型并刷新未启用的旧默认值（保留所有已启用自定义）
omen models table     # 只读表格：查看源 ID、池名、优先级、并发上限、剩余额度、成功率与延迟
omen models           # 启动交互式 TUI 编辑器
omen models validate  # 校验 models.jsonc 语法与约束
```

发现机制：
- **Codex**：优先通过 `codex app-server --stdio` 调 `model/list`，失败时回退本地 `models_cache.json`；
- **OpenCode**：优先通过 `opencode api model.list`，空目录回退 `opencode models`；
- **Agy**：无头模式执行 `agy models`（自动剥离桌面 `DISPLAY`/`WAYLAND_DISPLAY`/`DBUS_SESSION_BUS_ADDRESS` 与 `BROWSER`）；
- **Gemini Web（`gemini-run-mcp`）**：读取 Omen 隔离目录（未导入时可回退扫描宿主机 `gemini-run-mcp` 状态目录）中的 `auth.json` 模型列表，自动映射为只读云端源，全部固定使用 `quota: "passive"` 且**不包含 `code` 写能力**（仅参与只读角色，永不接受 `access: "rw"`）：
  - `carbon` → Tier 4（Ultra，默认启用，`caps: ["read","plan","reason","audit"]`）
  - `neon` → Tier 3（Pro / Thinking，默认启用，`caps: ["read","plan","reason"]`）
  - `helium` → Tier 2（Fast，`caps: ["read"]`）
  - `auto`（池名 `gemini-auto`）→ Tier 1（保守档，`caps: ["read"]`）
- 已知模型族自动归类到内置逻辑池与等级（`tier 1–4`），未知新模型默认放入 `unclassified`，由操作员审核分类后再启用。

### 2.2 交互式编辑器与常用配置命令

在 `omen models` 交互界面中：
- 输入**编号**：切换该源的启用/禁用状态
- `p <行号> <优先级>`：修改优先级（数字越小越优先，例如 `p 5 0`）
- `c <角色> <池1> <池2> ...`：修改角色替代链（例如 `c core_coder sol sonnet astra`）
- `/关键词` 过滤列表、`/` 清除过滤、`r` 刷新、`s` 保存、`q` 放弃

命令行直接配置（`SOURCE` 为完整源 ID，推荐使用 `provider/model` 格式）：

```bash
omen models configure SOURCE '{"tier":3,"caps":["read","code","reason"],"groups":["shared-subscription"],"effort":"high"}'
omen models add SOURCE sol
omen models enable SOURCE
omen models disable SOURCE
omen models prefer SOURCE                 # 将该源设为同池 priority=0 首选
omen models chain core_coder sol astra    # 修改角色默认池链
```

### 2.3 路由与排序规则

- **模型选择优先级**：节点级 `nodes[i].model` → 运行级 `model` → 会话/请求级 `overrides` → `profile` → 角色默认 `chain`。
- **逻辑池 vs 精确源 ID**：
  - 传入逻辑池（如 `"model": "flash"`）：在该池所有符合仓库授权、能力标签、健康状态与预算的启用源中择优；首选源满载、限流或退避时自动在同池溢出；
  - 传入精确源 ID（如 `"model": "provider-a/deepseek-v4.1-flash"`）：强锁定该源，等待、失败或被撤权都不会自动切到其他供应商；若源 ID 与池名同名，源 ID 优先；
  - 省略 `model`：遵循角色链、最低等级（`tier`）、能力标签（`caps`）、上下文长度与**接续不降级**规则。
- **同池严格可传递排序**（与注册顺序无关）：
  1. `priority` 升序（越小越优先，例如设置首选源 `0`、备选源 `10`、兜底源 `20`）
  2. 新鲜剩余额度降序（`remaining` 越高越先用）
  3. 最近最多 100 次可归因执行的平滑成功率（按 10% 分桶）
  4. SQLite `source_latency` 记录的真实模型文本 TTFT EWMA 延迟升序
  5. 精确成功率与源 ID 字典序打破平局

---

## 3. 认证管理、账号隔离与代理配置

### 3.1 共享账号（`shared`）与隔离账号（`isolated`）

默认 `accountScope: "shared"`，所有信任域内的项目共享同一套 Omen 专用认证目录：
- 路径：`${XDG_STATE_HOME:-~/.local/state}/omen/accounts/shared/<engine>/<account>`（默认账号名 `default`）。
- 可通过 `omen models configure SOURCE '{"account":"team2"}'` 为同引擎切分多个具名账号。
- 对高敏或互不信任的仓库，授权时加 `--isolated`：

```bash
omen repo restricted /path/to/secret-repo --network --isolated
omen auth login restricted codex/gpt-6.3-astra
```

### 3.2 一键导入宿主登录态、交互式登录、核验与刷新

#### 方式 A：从宿主机安全导入现有登录态（推荐：`omen auth import`）

如果你本机已经在宿主机终端里登录好了 `codex`、`opencode`（含自定义 HTTP/本地回环 API Provider）、`agy` 或 `gemini-run-mcp`，无需手动拷贝文件，直接用 `omen auth import` 一键同步到 Omen 隔离目录：

```bash
# 一键扫描并导入本机已存在的 codex / opencode / agy / gemini 登录态（未登录的引擎自动跳过并回报）
omen auth import all

# 按引擎单独导入（默认导入到 shared/default，自动校验并通知 omend 重新开放调度）
omen auth import codex
omen auth import opencode
omen auth import agy
omen auth import gemini

# 最小权限：仅导入 OpenCode 中的某一个 Provider（增量合并，不影响已导入的其他 Provider）
omen auth import opencode <provider-name>

# 导入到具名账号、隔离仓库，或从指定备份 HOME 导入（支持 --offline 离线核验）
omen auth import codex --account team2
omen auth import restricted codex/gpt-6.3-astra
omen auth import opencode --from /path/to/backup-home --offline
```

`omen auth import` 内置严格的 **Fail-Closed 安全与清洗机制**（切勿用 `cp` 直接拷贝宿主文件）：
- **严格白名单**：只导入引擎运行必需的凭据与配置文件，**绝不拷贝** `brain/`、`conversations/`、`history.jsonl`、`sessions/`、`shell_snapshots/` 等私人聊天记录或任意其他目录；
- **Gemini Web 最小凭据清洗**：先在宿主机执行 `gemini-run-mcp auth login`（令牌过期时在宿主机执行 `gemini-run-mcp auth refresh`），随后运行 `omen auth import gemini`。导入过程**仅提取并清洗 `auth.json`**，绝不泄漏宿主机上的 `cdp-profile/`、`sessions/`、`outputs/` 等浏览器配置或会话产物；
- **macOS 钥匙串自动导入（Agy）**：在 macOS 上，`agy` 默认将 OAuth 凭据写入登录钥匙串（`gemini / antigravity-unified`）。在 **Mac 本地终端**（钥匙串已解锁状态，非 SSH）运行 `omen auth import agy` 时，Omen 会自动通过 `/usr/bin/security` 读取并解码（兼容直出 JSON、`go-keyring-base64:` 与十六进制编码）后写入 Omen 隔离目录 `0600` 文件；此后后台 `launchd`、Apple Seatbelt 沙箱以及 SSH 会话下的 `omen models sync` 均走该隔离文件，不再触碰宿主钥匙串（显式 `--from` 备份目录导入绝不读取宿主钥匙串）；
- **OpenCode 深度清洗**：自动剔除宿主 `opencode.json` 中的 `mcp`/`plugin`/`instructions` 等非认证区块；对 `opencode.db` 执行 SQLite 一致性备份，清空全部历史会话表、Blob 表、`env_secret` 与已停用（`active=0`）历史密钥，执行 `VACUUM` 彻底清除空闲页字节残留，并校验完整表结构兼容性；
- **增量轮换无残留**：按单个 Provider 轮换密钥时，自动清理被更高优先级容器或旧 `auth.json` 遮蔽的陈旧密钥，防止出口代理继续命中旧 Key；
- **防误擦与原子回滚**：仅含配置文件（如只有 `config.toml` 或只有 `baseURL`、无实际凭据）的目录会被拒绝而不会擦除既有登录态；拒绝符号链接、硬链接、非本用户属主、超 8 MiB 文件及自导入；提交前对所有受影响目标做同文件系统原子备份，中途遇任何 I/O 或磁盘满错误均可零新空间回滚且绝不误清已有认证冷却。

#### 方式 B：沙箱内全新交互式登录、核验与刷新

```bash
omen auth status                            # 核验三引擎默认共享账号（Agy 默认在线核验）
omen auth status --offline                  # 全离线核验
omen auth status codex                      # 检查指定引擎
omen auth status opencode google-ai-plan    # 检查指定 OpenCode Provider
omen auth status REPO SOURCE                # 检查特定仓库的授权源

omen auth path codex                        # 查看专用凭据目录路径
omen auth login codex                       # 在独立无项目挂载沙箱内交互式登录
omen auth login codex --account team2       # 登录具名账号
omen auth login opencode <provider>
omen auth login agy
omen auth refresh codex                     # 刷新 OpenAI 托管 ChatGPT 登录令牌
```

| 引擎 | 核验方式 / 命令 | 返回含义 |
|---|---|---|
| Codex | 断网运行 `codex login status` | `signed_in` 表示识别到本地有效登录 |
| OpenCode | 断网运行 `opencode auth list --standalone --format json` | `configured` 表示存在集成凭据；空数组为 `signed_out` |
| Agy | 默认联网运行 `agy login --status`（`--offline` 时断网） | `signed_in` 表示核验成功；离线或超时返回 `unverified` |
| Gemini Web | 校验隔离投影中的 `.local/state/gemini-run-mcp/auth.json` 与 `gemini-run-mcp` 可执行文件 | `authStatus: "ok"` 且含非空 `cookie` 与身份字段返回 `signed_in`；过期或缺失文件返回 `signed_out`；未安装 CLI 返回 `missing` |

安全设计：
- 凭据在 `projection-cache` 中按“账号 + 授权代次”保存为只读投影（目录 `0700`、文件 `0400`），任务沙箱绝不把修改后的认证文件回写到主账号目录；
- **OpenCode HTTP / 本地回环 API Key 脱敏**：投影进沙箱的 `opencode.json` / `auth.json` / `opencode.db` 会将真实 API Key 替换为 `omen-proxy-injected`（并清除历史停用密钥与其他无关 Provider 的密钥），由宿主机 `EgressProxy` 按目标主机端口动态注入真实请求头。

### 3.3 代理配置与 `proxy.env`

- 在线任务、原生额度探测、登录管理和 Agy 在线核验仅传递 `http_proxy`、`https_proxy`、`all_proxy`、`no_proxy` 及对应大写变量，并自动在排除列表中合并 `127.0.0.1,localhost,::1`。
- 离线任务、验证命令、Codex/OpenCode 状态检查不传递任何代理变量。
- 运行 `omen init` 时，当前环境的合规代理变量会写入 `~/.config/omen/proxy.env`（权限 `0600`），由 `omend.service` 的 `EnvironmentFile=` 加载。修改宿主机代理端口后，在无在途任务时重新执行 `omen init --offline && systemctl --user restart omend.service` 即可生效。
- **切勿在代理 URL 中嵌入长期明文密码**。

---

## 4. 仓库授权与自动授权

### 4.1 单仓库注册与权限检查

```bash
# 查看所有已授权仓库 / 单个仓库
omen repo
omen repo demo

# 首次注册（省略源列表默认授予 sources: "*"，覆盖所有已启用源）
omen repo demo "$PWD" --network --write

# 显式限定特定源、验证命令、额外依赖目录和只读工具链目录
omen repo project2 "$PWD" codex/gpt-6.3-astra \
  --network --write \
  --tool-dir "$HOME/.local/bin" \
  --deps vendor \
  --verify python3 -m pytest -q

# 为已有只读仓库补充写权限（保留原有路径、源池与网络范围）
omen repo demo --write

# 仅允许特定任务调用 Agy 云端搜索工具（默认 web=false 显式拒绝）
omen repo research "$PWD" --network --web
```

只读预检授权（不创建任务、不消耗额度）：

```bash
omen roster '{"op":"check","repo":"demo","access":"rw"}'
```

### 4.2 按工作空间根目录自动授权

若你的个人项目集中在同一个父目录下（如 `$HOME/repos`），可开启自动授权免去逐个注册：

```bash
# 允许该根目录下的项目联网并创建隔离 Writer（默认 sources: "*"）
omen auto "$HOME/repos" --network --write

# 查看当前自动授权规则 / 定位当前目录对应仓库
omen auto
omen repo current

# 关闭自动授权并撤回所有自动登记项（手工注册的仓库不受影响）
omen auto off
```

规则细节：
- 允许将 `$HOME` 设为根目录，但 `$HOME` 本身、隐藏目录、依赖和构建缓存绝不会被自动识别为项目；
- 默认仅匹配调用者的真实工作目录或其 Git 根目录；追加 `--by-name` 时支持按唯一短名匹配（Git 项目名，或含 `.gitignore`/`package.json`/`pyproject.toml`/`Cargo.toml`/`go.mod` 的目录）；
- 手工只读授权始终优先于自动读写规则；预检（`check`）不会自动创建登记项，首次实际 `run` 时才落盘。

### 4.3 Grant 与 Facts 分离机制

- **Grant** 仅记录你的授权意图（`path`、`write`、`network`、`web`、`sources` 及可选显式 `--verify`/`--tool-dir`/`--deps`/`--egress-host`）。
- **Facts**（Git 状态、Writer 类型、项目依赖目录 `.venv`/`node_modules`、工具链路径、自动推断的验证命令）在每次 attempt 准入时**按实时仓库状态现算**，不写入安全指纹：
  - 仓库新长出 `node_modules` 或 `package.json` 不会导致在途写手被误判“授权变更”而中断；
  - 派发前 `intent()` 会在 1 ms 内预检验证命令可达性，缺失时立即报 `VERIFY_UNAVAILABLE`。

---

## 5. 五大 MCP 工具与工作流实战

所有 MCP 工具均有对应的等价 CLI 命令（`omen run|wait|read|control|roster '<JSON>'`，也支持 `-` 从 stdin 读 JSON）。

### 5.1 幂等提交与断线恢复原则

- 为每个逻辑请求生成**唯一且稳定的 `key`**；
- 若调用中途超时、断线或不确定是否提交成功，**先用原 `key` 调 `omen_wait`** 查询，不要直接换新 `key` 重复提交：

```json
{"key": "pr-audit-20261224-01"}
```

### 5.2 `omen_run`：单任务、内置工作流与自定义 DAG

<a id="roles"></a>

#### 角色速查

单任务省略 `role` 时默认使用 `scout`，只有同时指定 `model` 和 `access: "rw"` 时默认使用 `core_coder`。自定义 `nodes` 的每个节点都要提供 `role`。内置多节点工作流自行分配角色。角色决定路由，写入仍需仓库授权与任务访问权限。

| 标准角色 | 常见用途 |
| --- | --- |
| `scout` | 只读探索、定位代码 |
| `bulk_reader` | 批量阅读 |
| `coordinator` | 规划与协调 |
| `core_coder` | 实现与修改 |
| `quick_runner` | 小型编码、测试检查 |
| `strict_auditor` | 严格审查 |
| `sanitized_auditor` | 审查已脱敏材料，调用方负责脱敏 |
| `algorithm_specialist` | 算法推理 |
| `documentation_artisan` | 文档梳理 |

可用 `omen_roster` 传入 `{"op":"list"}` 查看当前名称，或用 `{"op":"show"}` 查看路由配置。若只配置了两个角色，输入 `auditor` 可能直接返回 `Unknown role "auditor". Available roles: scout, strict_auditor`。从返回列表选取名称更正即可。

支持 4 种内置 `workflow`：
- `single`（默认）：单节点执行
- `review4`：4 视角并发只读审查
- `implement-audit`：1 个 Writer（`rw`）+ 2 个依赖该 Writer 工作区的独立只读审查节点
- `plan`：先由 `coordinator` 规划有界子图，Omen 自动调度各节点并运行 `coordinator_review`（可批准、阻塞或指定原任务在原工作树内修复，默认最多修复 2 轮）

**示例 1：锁定具体模型的单节点审查**

```json
{
  "key": "audit-auth-01",
  "repo": "/abs/path/to/repo",
  "role": "strict_auditor",
  "model": "codex/gpt-6.3-astra",
  "access": "ro",
  "goal": "审查 src/auth/ 中的会话过期与并发竞争风险，给出具体文件与行号。",
  "waitMs": 30000
}
```

**示例 2：自定义多节点并行开发 + 独立复核 DAG**

```json
{
  "key": "feat-parser-01",
  "repo": "/abs/path/to/repo",
  "access": "rw",
  "model": "flash",
  "goal": "补齐解析器边界测试与错误处理，并由高阶模型独立复核",
  "nodes": [
    {
      "id": "impl_lexer",
      "role": "core_coder",
      "access": "rw",
      "verify": ["npm", "test", "--", "tests/lexer.test.mjs"],
      "goal": "只修改 src/lexer.ts 与 tests/lexer.test.mjs，补齐空输入与多字节边界测试"
    },
    {
      "id": "impl_parser",
      "role": "core_coder",
      "access": "rw",
      "verify": ["npm", "test", "--", "tests/parser.test.mjs"],
      "goal": "只修改 src/parser.ts 与 tests/parser.test.mjs，修复嵌套括号报错定位"
    },
    {
      "id": "audit_lexer",
      "role": "strict_auditor",
      "model": "astra",
      "deps": ["impl_lexer"],
      "goal": "审查 impl_lexer 的改动与测试覆盖率"
    }
  ]
}
```

> **提示**：独立并行 Writer 之间不会自动合并；请按文件/模块切分职责避免冲突，最后通过 `omen_control(op: "integrate")` 一次性合并与全量验证。只读审查节点一次只应依赖单一 Writer 的工作树。

#### 显式只读上下文包（`context`）与防虚假审查校验

云端只读引擎（如 Gemini Web / `gemini-run-mcp`）无法直接读取本地磁盘文件。`omen_run` 与自定义 DAG 中的 `nodes[i]` 均支持显式传入 `context` 对象，由 Omen 在宿主机侧完成路径安全校验与内容打包后投递给模型：

- `files`：相对仓库根目录的常规文件路径数组（按字面路径处理，最多 64 个文件；拒绝绝对路径、`..` 目录穿越及指向仓库外的符号链接）。
- `gitDiff`：支持 `"working"`、`"staged"`，或对象 `{"mode": "working" | "staged" | "ref", "ref": "<git-ref>"}`（本地上限 16 MiB，强制 `--no-ext-diff --no-textconv`）。
- `includeWriterDiff`：设为 `true` 时，自动附加上游冻结写手快照的差异摘要，供写手完成后的独立审计节点使用。

Omen 本地收集的文件与 diff 合计上限为 32 MiB。`gemini-run-mcp` 另按加入清单、行号等格式后的文本大小检查 `maxBundleBytes`，默认上限为 2.5 MiB（2,621,440 字节）。超限时任务在上传前即失败，请缩小范围或分批审查。

**防虚假审查（Anti-Fake-Review）硬约束**：
- 当 `strict_auditor`、`sanitized_auditor` 或依赖写手产出的后续审查节点调度到 `gemini` 时，**必须**提供非空的 `context.files`、`context.gitDiff` 或 `context.includeWriterDiff`，否则准入直接报错 `GEMINI_CONTEXT_REQUIRED`；
- 任务完成时 Omen 会复核上下文投递证据（文件字节数、SHA-256 与 diff 字节数），若缺少有效投递证据则判定失败（`GEMINI_CONTEXT_EVIDENCE_MISSING`），防止云端模型在未收到真实代码的情况下输出“虚假审查”。

```json
{
  "key": "gemini-audit-01",
  "repo": "/abs/path/to/repo",
  "role": "strict_auditor",
  "model": "gemini/carbon",
  "access": "ro",
  "context": {
    "files": ["src/auth.ts", "tests/auth.test.mjs"],
    "gitDiff": { "mode": "ref", "ref": "HEAD~1" }
  },
  "goal": "审查本次认证逻辑改动是否存在越权或竞态风险，引用具体文件与行号。"
}
```

<a id="wait-many"></a>

### 5.3 `omen_wait` 一次等待多个运行

本分支需要同时更新 `omend` 和 `omen-mcp`，再重连主客户端。已发布的 v3.1.0 安装包只支持单运行等待。

#### 最先就绪的任务先交付

先用不同的 `key` 提交独立目标，保持 `waitMs: 0`。收齐运行 ID 后，只发一次等待请求。示例中的 ID 应替换为 `omen_run` 返回的实际值。

```json
{"runs":["run-a","run-b","run-c"],"mode":"any"}
```

假设 B 已完成，A 和 C 还在运行。下面是一份简化的返回值。

```json
{
  "complete": false,
  "ready": [
    {"run":"run-b","epoch":1,"task":"task-2","name":"main","state":"succeeded","seq":21,"at":1798500000000,"ref":"attempt-2","summary":"测试通过"}
  ],
  "next": {"runs":["run-a","run-c"],"cursors":{},"mode":"any","ms":120000}
}
```

1. 先处理 `ready`，按需用 `omen_read` 和 `ref` 读取证据。失败、阻塞、取消和 `reconcile` 也会唤醒等待者。判断成功要检查每项 `state`。
2. 处理完本页再保存 `next`。下一次直接把它当作完整参数传入。每个未完成的运行独立保留进度，未交付过结果的运行可以没有游标。单页最多 32 项，共享 512 个摘要 token。`more: true` 表示还有结果需要取出。
3. `complete: true` 表示这组运行已经全部结束且结果已交付完。断线或重启后用最后保存的参数继续，不要重复提交任务。重放较旧的请求可能再次看到同一结果，自动化程序可按 `(run, task, seq)` 去重。若手动重试已移出集合的运行，请把它重新加入等待列表。

每次可传 1–256 个不同运行 ID。只传本组 ID 对应的 `cursors`。批量请求与单运行参数 `run`、`key`、`targets`、`after` 互斥。每个已结束任务只取当前状态对应的最新终态事件，列表按事件序号排序。需要全部历史时用 `omen watch RUN`。

#### 时间与唤醒条件

- **能分头推进时用 `any`**。这是默认模式。一次等待共享一个截止时间，任意一个运行的任务有新终态即可返回，其他运行继续执行。
- **必须全部结束时用 `all`**。达到期限时也会交付当前可用的部分结果。单个慢任务会影响整组的返回时机。
- **只看当前状态时用 `ms: 0`**。批量等待省略 `ms` 时，普通请求默认 120 秒。MCP 客户端提供 `_meta.progressToken` 时默认 600 秒，每 20 秒发送一次进度通知。显式时限优先，超过协议上限的请求会被拒绝。客户端自己的超时设置也可能更短。
- **`expired: true`** 表示本次期限到达。中止等待或断开连接只移除订阅，不取消运行。单任务等待若到期且没有结果，MCP 会建议把下一次等待时限延长到原来的两倍，最低建议 30 秒，受当前连接上限约束。结果提前就绪仍会立即返回。

#### 单运行与现有 Agy 客户端

```json
{"run":"run-a","after":0,"mode":"all","ms":60000}
```

也可用提交时的 `key` 代替 `run`，省略 `ms` 默认立即查询。续等时保留原运行 ID 或键，合并 `next.after` 和 `next.ms`。不传运行 ID、列表或键时列出近期运行。

标识为 `antigravity-client` 的 MCP 客户端有时会依次执行同一轮生成的多条等待。对于同一连接向同一仓库提交的多个运行，单运行 `any` 长等待也会关注其他已知运行。其他运行先就绪时，返回的 `alsoReady` 只列出其 ID，原请求的 `ready` 始终只包含自身结果。可以直接用 `runs` 取回这些结果。

首个等待返回后 1 秒内，每个同组运行紧随其后的首次等待只查一次快照，避免再叠加整段超时。`yielded: true` 表示主动提前返回且当前运行暂无结果。此优化只记录当前 MCP 进程最近提交且尚在跟踪的至多 256 个运行。显式 `all`、`targets` 和单次快照保持原有语义。跨连接或跨仓库请显式使用批量接口。

#### 脚本和性能诊断

```bash
omen wait '{"runs":["run-a","run-b"],"mode":"any","ms":30000}'
omen watch run-a run-b
omen usage
```

多运行 `watch` 使用异步生成器，空超时由客户端内部续等，不打印空结果。上层消费完一批才请求下一批。在 MCP 上，一次工具调用只交付一次结果，空超时仍可能唤醒主模型。

服务端按运行 ID 索引订阅，检查 SQLite 已提交事件，只重新检查受影响的等待。无需为每个任务启动独立轮询器。进程重启后由持久事件和客户端保存的游标恢复。

`omen usage` 的 `metrics.waits` 记录本次守护进程启动以来的等待请求、活跃订阅、平均批量大小、取消和空超时。`emptyTimeoutRate` 以实际进入阻塞的请求为分母。Agy 的内部批量请求和快照也会计入服务端请求数。`batchDeliveryAgeMs` 统计最近 512 条批量结果从终态事件到服务端回复的年龄，包含首次查询前的时间和重读，不能直接用来推算主模型开始推理的时间。

#### 复现等待延迟测试

在源码目录执行 `npm run build && node tests/bench-wait.mjs`。脚本启动临时守护进程和真实 MCP stdio 连接，提交 4 个不能启动模型的排队任务，每次等待上限 500 毫秒。约 100 毫秒时向第 2 个任务发送取消请求，产生可重复的终态事件。三种路径均重复 5 轮。Agy 路径用 MCP 客户端名模拟串行调用。

| 同一台 Linux 主机的样本 | 开始等待至整批返回的中位数 | 发出取消请求至整批返回的中位数 |
| --- | ---: | ---: |
| 依次调用 4 次单运行等待 | 1508 ms | 1407 ms |
| Agy 兼容路径，仍依次发送 4 个请求 | 123 ms | 22 ms |
| 一次批量等待 | 112 ms | 12 ms |

测试只测等待和结果交付。它不包含模型推理，也不代表项目总耗时的降幅。系统集成测试另用一个模拟快任务和一个模拟慢任务验证实际成功结果的先后顺序。

### 5.4 `omen_read`：按需分页读取证据

```json
{"ref": "<ATTEMPT_REF>", "part": "answer", "tokens": 800}
{"ref": "<RUN_ID>", "task": "impl_lexer", "part": "diff", "cursor": 0, "tokens": 1200}
```

可选 `part`：
- `answer`：提炼后的最终回复（与多轮过程旁白分离，极省主会话上下文）
- `partial`：用 `omen_wait` 返回的 `ref` 按需恢复中断的 `final_answer` 草稿。也可用 `omen read <ATTEMPT_REF> --part partial --tokens 1200`，将 `next` 作为下一页的 `cursor`，直到返回 `null`。只读本次尝试的事件，超过 64 MiB 时停止恢复。检查 `stopReason`、`recoverableChars` 和缺口、乱序、截断或身份不明标记。若 `recoverable: false`，参见 `reason`。草稿始终为 `incomplete: true`、`verified: false`，不会覆盖 `answer`，不能作为验收依据。
- `transcript`：完整多轮思考与执行过程
- `diff` / `changes` / `staged` / `checkpoint`：写手的文件变更预览、清单与 CAS 冻结快照
- `verify`：自动验证命令的退出码与输出
- `events` / `operations` / `stderr` / `result`：事件流、工具调用审计日志、错误输出与终态摘要

### 5.5 `omen_control` 与 `omen_roster`

- **`omen_control`**（必须传入当前 `epoch`）：
  - `pause` / `resume`：暂停或恢复新增节点调度
  - `cancel`：取消整个运行并终止在途尝试
  - `retry`：手动重试失败或受阻节点
  - `adopt`：接管运行并递增控制 `epoch`
  - `integrate`：执行多写手零副作用合并预检与全量验证（可选 `merge: true`）
  - `accept`：确认验收通过并释放运行租约
- **`omen_roster`**：
  - `list` / `check` / `show` / `resolve`：只读查询授权与路由解析
  - `scope: "session"` 下的 `bind` / `chain`：仅在当前 MCP 连接内收窄角色候选池（如限制某会话只用 `astra`）
  - 持久配置修改（`enable`/`disable`/`prefer`/`sync`/`add`/`remove`）默认仅允许本机管理 CLI 执行；若需允许 MCP 修改，须在配置显式启用 `manageFromMcp: true` 并携带最新 `rev`。

### 5.6 只读任务冷续接（`resume`）

只读任务会在后台独立线程异步归档原生会话（Codex rollout / Agy conversation / OpenCode session export，单份上限 64 MiB），不阻塞主结果返回。紧接着对同一项目、同角色、同源提交 `omen_run` 并传入 `resume: "<TASK_ID>"` 时，Omen 会自动等待归档落盘并在新沙箱里无损续接对话上下文。

---

## 6. 多写手并行开发、自动验证与安全合入

### 6.1 不同目录状态的隔离策略

| 仓库状态 | 只读 Reader | 获准的写手 Writer |
|---|---|---|
| `VALID`（有有效 HEAD 提交的 Git 仓） | 私有只读 Git 投影（不暴露 `.git/config` 与可写 refs） | 独占 `linked worktree` + 独立分支 `omen/<task-id>` |
| `UNBORN`（刚 `git init` 尚无提交） | 隐藏 Git 元数据后只读 | 隔离副本（保留原 Git 元数据） |
| `NONE`（普通非 Git 目录） | 只读 | 隔离副本 |
| `BROKEN`（Git 元数据损坏） | 屏蔽异常元数据后只读 | 拒绝写入，修复 Git 后重试 |

### 6.2 自动验证与依赖/缓存注入

- 未显式指定 `--verify` 时，Omen 按项目文件自动识别 `npm`、`pnpm`、`yarn`、`cargo`、`go`、`pytest`；若均不匹配，Git 工作树运行 `git diff --check HEAD`，隔离副本执行文件完整性检查。
- 节点级 `node.verify` 仅允许**严格收窄**仓库的验证命令（如 `["npm", "test", "--", "tests/foo.test.mjs"]`），拒绝任何 shell 元字符与越权参数。
- 沙箱自动识别 `.venv`、`venv`、`node_modules` 及注册时的 `VIRTUAL_ENV`、`CONDA_PREFIX`、`NVM_BIN`，并按 lockfile/清单按需投影 `uv`/`bun`/`pnpm`/`cargo`/`go`/`node` 工具链（只读挂载），同时在 `/tmp/omen-cache`、`/tmp/target`、`/tmp/pip-cache` 提供独立可写缓存，并对已存在的 `node_modules/.cache`、`.vite` 叠加临时可写层。
- 验证全程在**完全断网**的冻结工作区内运行；若验证前后受管源文件发生非预期改变，自动暂停并要求人工核对。

### 6.3 Git 多写手一键安全合入（`integrate`）

当包含一个或多个 Git Writer 的运行全部成功时，执行：

```bash
# 通过 CLI（或在 MCP 中调用 omen_control(op: "integrate")）
omen integrate <RUN_ID>

# 仅当你希望同时快进合并到当前分支（要求主工作区完全干净且可 fast-forward）
omen integrate <RUN_ID> --merge
```

`integrate` 的内部保障流程：
1. **CAS 冻结校验**：直接基于各 Writer 验收通过的冻结 CAS checkpoint 构建预期树，防止写手后置篡改或隐藏文件绕过；
2. **零副作用冲突预检**：使用 `git merge-tree --write-tree` 在内存中预检多写手树合并是否冲突，完全不改动你的工作区与索引；
3. **合并树全量验证**：在只读冻结的合并候选树上执行一次完整的仓库级验证命令；
4. **原子推进分支**：验证通过后推进 `omen/run-<id>` 分支；只有显式传入 `--merge` 且主分支干净可快进时，才将成果推进到你的当前分支。

### 6.4 普通目录 / 隔离副本手动回写（`apply`）

隔离副本上限为 20,000 个条目、单文件 128 MiB、总受管内容 512 MiB（自动排除 `.git`、`node_modules`、`.venv`、`target`、`build`、`dist` 等）。审查通过后按任务逐个回写：

```bash
omen read '{"ref":"<ATTEMPT>","part":"changes"}'
omen read '{"ref":"<ATTEMPT>","part":"diff"}'
omen apply <TASK_ID>
omen control '{"op":"accept","target":"<RUN_ID>","epoch":1,"key":"accept-01"}'
```

`apply` 会校验源基线与验证摘要，遇冲突保留双方内容绝不静默覆盖；若跳过 `apply` 直接 `accept`，则只释放资源不回写源文件。

---

## 7. 并发控制、内存准入、配额与费用预算

### 7.1 并发与内存准入默认值（`models.jsonc`）

当前主分支新建配置或省略 `admission.workerBudgetMiB` 时默认使用自动预算。自动模式下省略 `workerMaxMiB` 时，所有任务共享 12 GiB（12288 MiB）预算上限。升级保留显式的数值预算和自定义上限。

已发布的 v3.1.0 安装包仍默认使用 6144 MiB 固定预算。要在该版本使用新默认值，在 `admission` 内同时设置 `"workerBudgetMiB": "auto"` 和 `"workerMaxMiB": 12288`，再运行 `omen models validate`。

以下为当前主分支的默认值。

```json
{
  "capacity": 128,
  "maxNodes": 128,
  "perRun": 512,
  "admission": {
    "hostReserveMiB": 4096,
    "workerBudgetMiB": "auto",
    "workerMaxMiB": 12288,
    "adaptiveMemory": false,
    "maxColdStarts": 4,
    "maxWriters": "auto",
    "maxVerifiers": 2,
    "maxIdleHosts": 4,
    "maxMux": { "codex": 8, "opencode": 8, "agy": 8, "gemini": 8 },
    "codexSessionMiB": 12,
    "opencodeSessionMiB": 16,
    "agySessionMiB": 64,
    "geminiSessionMiB": 12,
    "initialWindow": 4,
    "codexMiB": 384,
    "opencodeMiB": 640,
    "agyMiB": 512,
    "geminiMiB": 256,
    "writerMiB": 1536
  }
}
```

关键机制：
- **内存准入**结合 Linux 可用内存或 macOS 系统采样与任务承诺量。余量不足时排队，自动预算的配置方法见下节。
- **硬件级上限**：`systemd` 监管下每个 Host 单元自动绑定 `MemoryMax` 与 `MemorySwapMax=0`（禁止把重型编译挤进 swap 拖垮整机）。跑大型 Rust/C++ 编译时可按项目实测调整 `writerMiB` 与总预算上限。
- **同域进程复用（`maxMux`）**：Codex、OpenCode、Antigravity（`agy acp`）与 Gemini Web（`gemini-run-mcp`）同域只读会话支持单进程多路复用（默认 8 路，可配 `1–64`；Gemini Web 默认进程预留 `geminiMiB: 256`、每路会话增量 `geminiSessionMiB: 12`），空闲默认保活 `warmMs: 30000`；Writer、显式 `resume` 与依赖上游工作树的审查节点始终独占 Host。
- **Gemini Web 4 域名严格出口白名单**：Gemini Web 沙箱在内核 `--unshare-net`（Linux）/ Seatbelt 断网（macOS）基础上，仅通过 Omen `EgressProxy` 放行 4 个固定 Google 域名：`gemini.google.com`、`push.clients6.google.com`、`contribution-qw.usercontent.google.com`、`contribution-rt.usercontent.google.com`，拒绝任何其他外联请求。
- **AIMD 动态限流窗口**：每个联网源与上游账号维护独立 AIMD 窗口（初始宽度 `4`），稳定完成一窗则 `+1`，遇 HTTP 429 或过载立即减半并尊重 `Retry-After`（默认退避 3 秒），到期先放单路探针恢复。

<a id="agy-acp"></a>

#### Antigravity 多会话复用

本分支通过 [Antigravity 的 ACP 接口](https://antigravity.google/docs/ide/extensions/acp/)启动单进程 `agy acp`。同一仓库、模型源、账号、权限和执行环境下的普通只读任务可以共用 Host。每个任务有独立的会话 ID，分别接收输出、取消和归档。共享 Host 内的会话共享同一沙箱，进程退出会影响该 Host 上的所有活动任务。

- **升级**。先安装本分支构建的 Omen。已发布的 v3.1.0 安装包只接受 `maxMux.agy: 1`。新版本保留已有配置，若原值为 1，请将 `admission.maxMux` 中的 `"agy": 1` 改为 `"agy": 8`，或删除这个字段使用默认值。保留其他引擎的配置。
- **运行环境**。用 `omen doctor` 检查 `agyAcp.available`。启动时还会检查 ACP v1、会话关闭和恢复能力。旧版不支持时运行 `agy update`，再重启 Omen 服务。只读任务不会回退到旧的单会话命令。Linux 已用 Agy 1.6.4 验证。
- **隔离与取消**。写任务独占进程并沿用原生 stream-json 写入审计。显式 `resume` 在独占 Host 中恢复已归档的会话。审查上游写手快照、环境无法核验的任务也不参与复用。设置为 1 可禁止同一 Host 同时运行多个任务，若还需禁用空闲复用，可将仓库的 `warmMs` 设为 0。
- **预算**。首个只读会话默认预留 `agyMiB: 512`，每增加一路默认计入 `agySessionMiB: 64`。8 路合计预留 960 MiB。宽度允许 1–64，实际并发还受内存压力、模型窗口和配额限制。Gemini Web 走独立的 `maxMux.gemini` 配置。
- **验证**。执行 `omen models validate`，用 `omen usage` 确认 `admission.maxMux.agy`。向同一个 Agy 模型提交多个独立只读任务，在 `omen ps --hosts` 中观察同一 Host 上的会话数。

<a id="adaptive-memory"></a>

### 7.1.1 让预算跟随机器负载

在 `${XDG_CONFIG_HOME:-$HOME/.config}/omen/models.jsonc` 现有的 `admission` 内合并下列字段，保留原有模型与授权。下面以一台同时运行 IDE 的 16 GiB 机器为例。

```json
{
  "workerBudgetMiB": "auto",
  "hostReserveMiB": 4096,
  "workerMaxMiB": 8192,
  "maxColdStarts": 2,
  "maxWriters": "auto",
  "readerReserveMiB": 512,
  "readerReserveSlots": 1,
  "readerReserveColdStarts": 1,
  "verifyReserveMiB": 512
}
```

执行 `omen models validate`，再用 `omen usage` 查看服务端 `admission`。如果仍显示旧值，先检查配置路径与校验结果，等待服务重新载入。

| 模式 | 配置 | 适用场景 |
| --- | --- | --- |
| 固定预算 | `workerBudgetMiB: 6144`，`adaptiveMemory: false` | 使用固定上限，按预留和实测值保守估算 |
| 固定上限内动态估算 | 数值预算加 `adaptiveMemory: true` | 给 Omen 固定份额，允许稳定后的轻量进程释放部分预留 |
| 自动预算（默认） | `workerBudgetMiB: "auto"` | 直接启用动态估算，可用 `workerMaxMiB` 调整默认 12 GiB 上限 |

`"auto"` 自带动态估算，即使 `adaptiveMemory` 为 `false` 也会生效。该开关用于在数值预算下单独启用动态估算。

调度器同时检查主机可用内存、`hostReserveMiB`、适用的 cgroup 余量和已承诺的容量。数值预算与 `workerMaxMiB` 同时存在时取较小值。进程刚启动或测量不可靠时保留保守预估，稳定后参考近期峰值、会话增量和安全余量。验证进程仍保守计入。预算用于判断能否派工，无法保证外部进程突然抢占内存时系统永远不发生 OOM。

| 机器内存 | 主机预留 MiB | 自动预算上限 MiB | 同时冷启动上限 |
| --- | ---: | ---: | ---: |
| 16 GiB | 4096 | 8192 | 2 |
| 32 GiB | 6144 | 20480 | 4 |
| 64 GiB | 8192 | 45056 | 6 |

以上是按机器调整上限的示例，Omen 不会按机器容量自动选择表中的上限。先固定同一份工作负载，再逐项调整。大型编译先看单个 Writer 峰值，再增加并发。

| 压力 | 新任务的处理方式 |
| --- | --- |
| Green | 按剩余预算、槽位和来源窗口准入 |
| Amber | 冷启动上限减半向下取整，最低 1。暂停新 Writer，Reader 仍需满足预算 |
| Red | 暂停新 Reader 和 Writer 的准入，等待压力缓解 |

读任务持续涌入时，调度器会为久候的 Writer 积累余量。反过来，`readerReserveMiB`、`readerReserveSlots`、`readerReserveColdStarts` 为 Reader 保留内存、槽位和冷启动机会，`verifyReserveMiB` 为验证留出内存。四项默认均为 0。需要写入时让预留冷启动数小于 `maxColdStarts`，预留槽位小于 `capacity`。

<a id="writer-concurrency"></a>

#### 一次提交 100 个写任务会怎样？

当前主分支的 `admission.maxWriters` 默认为 `"auto"`。写手与读任务共享全局容量，调度器根据内存、模型窗口和可用槽位继续派工。需要单独限制写手时，设为 1–256 的整数。上限调低时，已运行的任务会继续，后续任务等到有空位再启动。

- **提交与执行**。默认 `maxNodes: 128`，一张任务图可以提交 100 个独立写节点。所有任务合计受 `capacity: 128` 限制，写手还要给 `readerReserveSlots` 留出空间。
- **启动与运行**。默认 `maxColdStarts: 4`，引擎就绪后释放冷启动名额。已有 4 个写手在执行时，只要资源允许，仍可启动更多。联网任务还要遵守上游账号与来源窗口。
- **内存**。默认每个写手预留 `writerMiB: 1536`。在默认预留策略下，12 GiB 预算全部给写手时最多容纳 8 个。100 个同时运行仅写手预算就需要 150 GiB，另需主机余量。把 `maxWriters` 设成 100 不会绕过内存检查。
- **工作区**。同仓库创建 Git 工作树时保护共享的 Git 元数据，工作树就绪后可以并行写入。普通目录的隔离副本仍受源目录写锁约束。

**从旧版升级**。v3.1.0 安装包仅接受 1–64 的数字上限。先升级到当前主分支，再从 `models.jsonc` 的 `admission` 中移除旧的 `"maxWriters": 3` 或改成 `"auto"`。显式数字会保留。运行 `omen models validate` 校验，并用 `omen usage` 核对服务实际加载的值。

**排队排查顺序**

1. `omen ps --hosts` 区分等待、运行与空闲 Host。`omen usage` 的 `hosts[].used / width` 显示复用情况，`reservedMiB` 是预留估算。
2. 对照 `admission` 里的并发上限、系统可用内存与 Linux cgroup 限制。压力持续偏高时先降低 `maxColdStarts` 或 `maxWriters`。
3. 若内存充足，检查 `providerWindows`、`cooldowns` 和 `quota`。来源退避时，调高内存预算无助于恢复吞吐。

<a id="io-bench"></a>

### 7.1.2 验证高并发下的重复 I/O

同轮同仓库的只读候选任务复用一次环境签名计算。多个审查任务需要相同冻结视图时，调度器合并在途构建，复用前检查依赖与视图状态。依赖变化会触发重新检查。Host 的实时事件按事务批量应用，每轮最多处理 200 条。每个任务的独立证据仍需持久化。

写入侧也会去重。保存检查点时，内容寻址存储（CAS）复核已验证对象的文件身份和元数据。命中后复用已有对象，跳过相同内容的临时文件写入。对象被驱逐或损坏时回到完整校验与写入路径。清单、引用和事务仍需更新。

在 Linux 源码目录运行以下命令，无需模型账号。

```bash
npm ci --ignore-scripts
npm run build
node tests/bench-io.mjs
```

脚本依次启动四个独立的 Node 进程，每档一个，分别提交 1、10、50、100 个同仓库只读节点。每档使用临时仓库和新的 SQLite 文件。测量从数据库初始化后到首次扫描、环境预热完成为止，关闭数据库和清理临时文件在计时范围外。为隔离调度开销，环境解析在同一进程执行，模型进程数为 0。

- `scans` 和 `warms` 分别统计签名计算与环境预热次数，每档均断言为 1。
- `readKiB` 和 `writeKiB` 来自 `/proc/self/io` 的 `read_bytes` 和 `write_bytes` 差值。页缓存、临时目录所在文件系统和 SQLite 写回时机都会影响结果。
- `rssMiB` 是扫描结束时进程的常驻内存，包含 Node 运行时。[样本数据](./README.md)使用 Linux 和 Node.js 22.23.4。

该测试无法推算整机 SSD 寿命或 Agent 的实际文件读取量。完整引擎验收见第 9 节。

### 7.2 额度策略（`quota`）

每个模型源支持三种 `quota` 模式（默认 `passive`）：
- `passive`：根据真实执行反馈与限流响应动态更新；
- `native`：每分钟在授权网络与专用账号下探测 Codex 或 Agy 官方额度窗口（可用 `quotaBucket` 指定目标桶 ID；OpenCode 与 Gemini Web 仅支持 `passive`/`manual`），未知或过期快照不会盲目放行；
- `manual`：适配无标准额度 API 的供应商，通过 `omen usage set REPO SOURCE PERCENT` 写入 5 分钟有效的剩余百分比快照。
- 共享同一订阅额度的多个源应配置相同的 `groups` 数组，以便故障与限流联动熔断。

### 7.3 微美元预算与计费核销（`money` / `pricing`）

除了默认调度单位（`daily`、`perRun`、`perTask`），还可按**整数微美元**（`1 USD = 1,000,000`）配置严格费用预算（单价为每百万 token 微美元）：

```json
{
  "money": {
    "daily": 5000000,
    "perRun": 2000000,
    "perTask": 1000000,
    "maxUpgradeRatio": 2
  }
}
```

```json
{
  "pricing": {
    "version": "custom-2026",
    "reserve": 250000,
    "input": 1000000,
    "output": 3000000,
    "cached": 100000,
    "daily": 5000000
  }
}
```

准入前原子预留 `reserve`，完成后按 Provider 回报费用或 usage 自动结算；若缺少计量或实际费用超预留，系统会暂停该源保护账单，核实后执行 `omen receipt <ATTEMPT> <MICRO_USD>` 登记账单再按需 `retry`。

---

## 8. 可观测性、垃圾回收与故障恢复

### 8.1 实时观察命令

```bash
omen ps                         # 查看当前后台活跃 Agent、所属调用方会话/目录与宿主容器（人类友好总览）
omen ps -a                      # 包含最近已结束的运行记录（默认最近 20 个，可用 -n/--limit N 调整）
omen ps -w                      # 宽屏模式：展开完整 Run/Attempt/Host ID、路径与目标摘要
omen ps --repo my-app           # 按目标仓库或路径过滤
omen ps --caller agy            # 按调用方客户端、窗格、会话 ID、PID 或调用目录过滤
omen ps --watch                 # 每 2 秒自动刷新实时视图（Ctrl+C 退出）
omen ps --json                  # 输出结构化 JSON 供脚本消费
omen doctor                     # 检查版本、daemon 连接、监管模式与依赖命令
omen usage                      # 查看内存准入、Host 复用槽位、AIMD 窗口、各源计费与热命中率
omen usage refresh              # 立即触发后台原生额度刷新
omen watch <RUN_ID>             # 实时追踪运行事件流
omen attach <RUN_ID>            # 附着查看运行状态与产物
omen logs <ATTEMPT> --follow    # 追踪单次尝试的原始原生事件
```

### 8.2 自动与手动垃圾回收（`omen gc`）

后台每 6 小时自动执行一次安全 GC，也可随时手动触发：

```bash
omen gc --dry-run               # 预览将被回收的过期工作树、分支、副本、CAS 与失效 socket
omen gc --ttl-hours 24          # 回收超过 24 小时的已结束运行产物
omen gc --prune-objects         # 同步清理无引用的孤儿 CAS 对象
```

GC 内置 `/proc` 开放句柄与 `cwd` 检查、独立 `gc_batches` 状态机以及崩溃恢复回滚，绝不会误删仍在运行或处于 `reconcile` 状态的任务产物。

### 8.3 故障自动换源 vs 人工核对（`reconcile`）

- **自动换源接续**：遇到可归类错误（限流、额度用尽、认证过期、过载）且确认原进程树已退出、工作区检查点一致、无未知外部副作用时，自动切换同池/上位替代源继续执行。认证失败会按“任务 + 账号 + 授权代次”精确排除该失效来源，直到重新登录刷新代次后恢复。
- **准备失败（`PREPARE_FAILED`）**：尚未把任务交给模型即失败时，立刻释放预算预留，修复条件后手动 `retry` 即可。
- **结果不确定（`reconcile`）**：若联网命令可能已产生外部副作用或写入状态不明，Omen 会停止在 `reconcile` 并锁定租约，**绝不擅自重放**。本机操作员核查日志与 Git 后，运行：

```bash
omen reconcile <ATTEMPT> <TASK_ID>
```

### 8.4 数据库升级与常见报错速查

- 升级 Omen 版本前，先通过 `omen ps` 确认无活跃运行，使用 [1.6 无缝升级与现有机器迁移](#16-无缝升级与现有机器迁移) 中的 SQLite `VACUUM INTO` 命令备份 `${XDG_STATE_HOME:-~/.local/state}/omen/omen.db`（确保包含全部未落盘 WAL 事务），再升级并重启守护进程；首次启动新版会自动完成 SQLite schema 平滑迁移。

| 常见错误 | 原因与处理方式 |
|---|---|
| `REPO_NOT_REGISTERED` | 该目录尚未授权；执行 `omen repo <id> <path> --network [--write]` 或配置 `omen auto` |
| `REPO_READ_ONLY` | 仓库仅授予只读权限；只读任务传 `access: "ro"`，需要写入则执行 `omen repo <id> --write` |
| `VERIFY_UNAVAILABLE` | 1 ms 预检发现验证命令在工具链中不可达；检查 `--tool-dir`、`--verify` 或安装对应测试工具 |
| `VERIFY_DEPENDENCY_COLLISION` | 合并树中的修改路径与自动挂载的只读依赖目录冲突；核对改动文件清单或显式调整 `--deps` |
| `Invalid session edit` | `omen_roster` 传入了不支持 `scope: "session"` 的编辑操作（如 `prefer`/`enable`）；改用 `omen models ...` CLI 或仅在会话内使用 `chain`/`bind` |
| `omend disconnected` | 守护进程未运行或 SSH 转发中断；Linux 检查 `systemctl --user status omend.service`，macOS 重建 SSH socket 转发后用原 `key` 调 `omen_wait` |

---

## 9. 开发构建与全套自动化验收

以下所有常规开发、回归、压力与百路并发验收均使用本地回环模拟或隔离目录，**不会提交任何真实云端计费推理**：

```bash
# 类型检查、构建与 SKILL.md 自动同步
npm ci --ignore-scripts
npm run typecheck
npm run build
npm run sync:skills

# 单元与系统集成测试（含 3.0.1 崩溃注入与并发 GC 全量回归）
npm test
npm run test:system
OMEN_SYSTEM_TEST=1 OMEN_SUPERVISION=process node --test tests/system.test.mjs

# 真实引擎隔离烟测（Codex / OpenCode / Agy 正反权限核验）
npm run test:engines

# 调度吞吐与延迟基准测试
npm run bench
node tests/dispatch-bench.mjs

# 6400 任务 / 7680 尝试 / 1280 换源综合压力测试
npm run stress

# 16 路 / 100 路重启接管 / 100 路满载强杀六组原生并发验收（需 >= 7.5 GiB 可用内存）
npm run test:hosts
```

> 仅 `tests/subscription.mjs` 会向真实云端订阅发送合成探针请求（可能产生费用），默认未加入任何 `npm run test*` 脚本，仅在显式授权时手工运行。
