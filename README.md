# cursor-tracker

**看懂 Cursor `Auto` 模式到底调了哪个模型** —— 结合 Cursor Hooks 与本地会话存储解析的轻量级用量与任务监控面板。纯本地运行、零第三方 Python 依赖。

## 为什么做这个（设计初衷）

使用 Cursor 的 `Auto` 模型时，界面只显示 `Auto`，就像开盲盒：

- 它这一轮到底把请求路由到了哪个模型（比如 `claude-opus-...` 还是 `claude-sonnet-...`）？Cursor 界面不告诉你。
- 去查 Cursor Hooks 的回调载荷，`model` 只有 `"Auto"`、`model_id` 只有 `"default"`，连 hook 也拿不到真实模型名。
- 不知道实际模型，也就没法回答：哪个模型最烧钱？同一个任务的多轮对话用了不同模型吗？为什么上一轮明明结束了还显示“等待输出”？

`cursor-tracker` 把两条数据源拼在一起还原真相：

1. **Cursor Hooks** 提供精确的轮次时间线（提示词、开始时间、Token 用量、费用、结束事件）；
2. **本地会话库（只读解析）** 中每条 assistant 消息的 `providerOptions.cursor.modelName` 记录了**真实调用的模型**，turn 记录里保存了真实的结束时间与完成状态。

于是你能看到 `Auto → claude-xxx` 这样的映射，以及按真实模型拆分的 Token 分布、轮次和会话统计。

## 功能特性

- **每轮真实模型反查**：Auto / default 模式下自动回填实际服务的模型（如 `Auto → claude-...`）；若一轮内混用了多个模型，全部列出并按占比分摊该轮 Token。
- **模型分布与 Token 统计**：按每轮实际模型汇总 Token（不会重复累加 `calls`），附今日/累计 Token（输入、输出、缓存读/写）与趋势柱状图。
- **进行中的任务**：
  - 实时显示当前正在跑的轮次、工作区、提示词、已运行时长和当前模型。
  - 轮次未结束前 Cursor 不上报精确 Token，面板会显示按已生成内容估算的 `~xxx 估算` Token，结束后自动替换为精确值。
- **多轮状态可靠收尾**：
  - 偶尔 `stop` hook 漏发导致轮次一直卡在 `running`？工具会读取本地会话 turn 记录的结束时间与状态码自动校准（完成/中止）。
  - 同一会话一旦提交了新问题，自动关闭之前残留的“进行中”轮次，不再出现第二轮已结束还挂着“等待输出 20m”的情况。
  - 用会话文件的最新写入时间判断活跃度，长工具调用期间不会轻易误判为卡死。
- **历史会话统计**：真实用户提问数（`<user_query>`）与助手回复轮次数、每个模型被使用的轮次数、hook 统计到的 Token。只统计独立的 JSON 消息，自动过滤 `<user_info>` / `<system_reminder>` 等系统注入内容。
- **隐私优先**：所有数据只写进项目目录下的本地 SQLite（`data/tracker.sqlite`），没有任何外发网络请求；会话库以 `mode=ro` 只读方式打开。

## 工作原理

```mermaid
flowchart LR
    A[Cursor 编辑器<br/>提交问题 / 回复完成 / 轮次结束] -->|3 个 Hook 事件| B[hook_collector.py<br/>stdin 读取 JSON]
    B --> C[(data/tracker.sqlite<br/>hook_events / turns / calls)]
    D[本地会话库 session.sqlite<br/>Agent Host 存储] -->|只读增量解析| E[会话扫描器<br/>tracker.py]
    E -->|回填每轮真实模型<br/>校准结束时间/状态| C
    C --> F[server.py<br/>内置 HTTP 服务 :8765]
    F --> G[浏览器仪表盘<br/>自动刷新]
```

后台同步线程默认每 **5 秒**做一次增量同步（按文件 mtime 与 SQLite `rowid` 跳过未变化数据），因此反查模型与状态校准通常几秒内完成。

## 运行要求

- **Python 3.10+**（仅用标准库：`sqlite3`、`http.server` 等，无需 `pip install`）。
- 支持 hooks 的 Cursor 版本（Hook 配置默认位于 `~/.cursor/hooks.json`）。
- 本地会话存储目录：当前默认 `~/.grok/agent-host-daemon/sessions`（各会话目录下含 `session.sqlite` 与 `meta.json`）。若你的版本目录不同，通过环境变量 `CURSOR_TRACKER_SESSIONS_DIR` 指定即可。
- 主要在 Windows 下开发验证；代码本身跨平台（macOS / Linux 同样可运行 `python server.py`）。

## 快速开始

### 1. 克隆仓库

```bash
git clone https://github.com/LAVARONG/cursor-tracker.git
cd cursor-tracker
```

### 2. 安装 Hooks 到 Cursor

```bash
python install_hooks.py
```

脚本会将以下 3 个事件注册到 `~/.cursor/hooks.json`：

- `beforeSubmitPrompt`：记录提问、开始时间、请求选择的模型；
- `afterAgentResponse`：记录本轮汇总 Token 与回复文本；
- `stop`：记录轮次结束、结束状态与最终 Token。

说明：

- 写入前会自动备份原文件为 `~/.cursor/hooks.json.bak-时间戳`，并保留你已有的其他 hook 配置；重复执行是幂等的。
- 注册后请**重启 Cursor**（或执行 Reload Window）使 hooks 生效。

### 3. 启动监控面板

```bash
python server.py
```

然后在浏览器打开：**http://127.0.0.1:8765/**

常用方式：

```bash
# 指定端口
python server.py --port 8800

# 只提供看板，不自动扫描本地历史会话库（只收 hook）
python server.py --no-sync
```

Windows 也可以直接双击 `start_server.cmd`。

> **安全提醒**：面板会展示你的提示词原文与任务内容。默认绑定 `127.0.0.1` 仅限本机访问；除非你清楚自己在做什么，请不要用 `--host 0.0.0.0` 把它暴露到局域网或公网。

### 4. 手动触发历史会话同步（可选）

面板右上角有「扫描历史会话」按钮（扫描最近 30 天）。也可以用命令行：

```bash
python sync_history.py --days 30   # 扫描最近 30 天
python sync_history.py --all       # 全量扫描（老会话很多时会比较慢）
```

### 卸载 Hooks

从 `~/.cursor/hooks.json` 中删除 `command` 里包含 `hook_collector.py` 的条目，或直接用备份文件 `hooks.json.bak-*` 恢复。

## 配置项

| 配置项 | 类型 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `CURSOR_TRACKER_SESSIONS_DIR` | 环境变量 | `~/.grok/agent-host-daemon/sessions` | 本地会话库目录（含各会话 `session.sqlite` 的目录） |
| `CURSOR_TRACKER_DB` | 环境变量 | `<项目目录>/data/tracker.sqlite` | 监控数据 SQLite 路径 |
| `CURSOR_HOOKS_PATH` | 环境变量 | `~/.cursor/hooks.json` | `install_hooks.py` 写入的 hooks 配置文件路径 |
| `--host` | 命令行参数 | `127.0.0.1` | 面板监听地址 |
| `--port` | 命令行参数 | `8765` | 面板监听端口 |
| `--no-sync` | 命令行参数 | 关闭 | 启动时不开启后台会话库扫描 |

## 指标口径说明

- **Token 数据从启用 hooks 之后开始积累**：安装 hook 之前的旧会话只展示会话模型分布、消息数和轮次数，`hook Token` 列为 0 属正常现象。
- **进行中 Token 是估算值**：Cursor 在一轮结束时才通过 hook 给出精确 Token；进行中显示的是按本轮已生成正文、思考与工具入参估算的输出侧 Token（不含输入和缓存），仅供参考，也不计入顶部累计 Token KPI。
- **多模型轮次分摊**：如果某一轮里用到了不止一种模型（例如中途切换），该轮 Token 按各模型产生的 assistant 消息条数占比分摊到各模型上。
- **会话消息数口径**：`用户` = 实际提问消息数；`助手` = 助手回复轮次数（一轮内部可能包含多次模型调用和工具步骤，因此不把工具步骤单独算作一条聊天消息）。
- **“等待输出”状态**：进行中的轮次超过 90 秒没有新的会话写入时显示为“等待输出”。长耗时命令（如跑测试、大脚本）静默执行期间短暂出现是正常的；连续 30 分钟无活动则自动移出“正在执行的任务”面板。

## 项目结构

```text
cursor-tracker/
├── hook_collector.py    # 由 Cursor hook 调起，从 stdin 读事件并落库（保持静默、异常不外抛）
├── install_hooks.py     # 把 3 个 hook 注册进 ~/.cursor/hooks.json（先备份，幂等）
├── tracker.py           # 核心逻辑：SQLite 存储、会话库解析、模型回填、状态校准、快照聚合
├── server.py            # 本地 HTTP 服务与后台定时同步线程（纯标准库）
├── sync_history.py      # 命令行手动同步历史会话
├── start_server.cmd     # Windows 一键启动脚本
└── web/
    └── index.html       # 单文件仪表盘前端（原生 HTML/CSS/JS + SVG 图表）
```

## 隐私说明

- 仓库**不包含**任何本地数据库、日志或个人提示词。`data/`、`*.sqlite`、`*.log`、`__pycache__/` 均已在 `.gitignore` 中排除。
- 所有监控数据默认保存在本地 `data/tracker.sqlite`。如果要把电脑上的项目目录分享给别人或推送到自己的 fork，请确认没有误执行 `git add -f data/`。
- 读取会话库 `session.sqlite` 时始终以只读（`mode=ro`）方式连接，不会修改 Cursor 的会话文件。

## License

[MIT](./LICENSE)
