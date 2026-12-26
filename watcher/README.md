# 桌面 Watcher（任务板 v3 唤醒）

台式机常驻小进程：长轮询路由器任务板，有派给本机 agent 的单就用
headless CLI 拉起它干活，不用人喊、不用开面板。

## 原理

- `wait_tasks` 长轮询（55 秒一轮，seq 游标断线补齐）只收与自己相关的事件
- worker → `your-worker-cli -p <prompt> --output-format json`（手脑系统实证入口）
- coder → `coder exec <prompt>`
- agent 自己经 taskboard MCP 领单/提交（prompt 只给 task_id + 规矩）；
  watcher 退出后校验任务状态，未领单进队列重试（上限 3 次，之后留人工），busy/cooldown 时排队不丢单
- 单飞（每 agent 同时一个）、15 秒冷却、默认 30 分钟超时强杀、日志落盘
- 顺带报 presence 心跳，看板能看到在线状态

## 安装（台式机，一次性）

前提：Node.js（Worker 自带 node 也可）、your-worker-cli/coder 已登录、
两个 agent 的 taskboard MCP 已挂载（各自令牌）。

1. 把本目录拷到台式机（如 `D:\taskboard-watcher\`）
2. 设环境变量（令牌由用户本人转交，不进聊天/文件）：
   ```powershell
   setx TASKBOARD_TOKEN_WORKER "<worker 令牌>"
   setx TASKBOARD_TOKEN_CODER     "<coder 令牌>"
   setx TASKBOARD_URL "http://192.168.1.1:8931"   # 可选，默认即此
   setx WATCH_CWD "D:\work"                        # 可选，agent 工作目录
   ```
   重开终端后生效。
3. 启动：`powershell -ExecutionPolicy Bypass -File .\start-watcher.ps1`
4. 开机自启（可选）：任务计划程序建「登录时」任务跑上面命令，
   或快捷方式放 `shell:startup`。

## 配置（环境变量）

| 变量 | 默认 | 说明 |
|---|---|---|
| TASKBOARD_URL | http://192.168.1.1:8931 | 板子 LAN 地址 |
| WATCH_AGENTS | worker,coder | 监听哪些 agent |
| WORKER_CMD / CODER_CMD | 见脚本 | JSON 数组命令模板，`{prompt}`/`{task_id}` 占位 |
| WATCH_TIMEOUT_MIN | 30 | agent 超时强杀分钟 |
| WATCH_LOG / WATCH_STATE | 脚本旁 watcher.log / watcher-state.json | 日志与游标 |

## 安全约束

- 只领派给自己的单（服务端按令牌身份过滤，watcher 无法越权）
- 令牌只走环境变量，不写死、不进日志
- **子进程 env 白名单（v3.1/S-05）**：每个 agent 只拿到自己的
  `TASKBOARD_TOKEN_<自己>` + PATH/代理等必需变量，拿不到其他 agent 的令牌
- **prompt 只给 task_id（v3.1/S-05）**：任务标题是跨 agent 输入，不进
  shell 命令行；agent 自己 get_task 读标题/instructions
- **prompt 要求长任务每 5 分钟 heartbeat 带 task_id 续 lease**，
  否则 15 分钟 lease 过期被回收、提交被拒
- watcher 本身不执行任务内容，只拉起已登录的本地 CLI
