# agent-bridge 0.4.3 升级包（未部署、未 push，等确认）

## 内容
- `taskboard` — mipsle softfloat 静态二进制（-trimpath -ldflags="-s -w"）
  sha256: 见打包汇报（与源码包同源构建）
- `upgrade.sh` — 新二进制 doctor 门禁（只读）→ 停 board 并确认
  进程退出 → 备份（含 .bak2）→ 替换 → 启动 → health 检查
  version=0.4.3（端口读 env 的 `TASKBOARD_PORT`，不硬编码）→
  失败自动回滚（先杀新进程确认退出，再恢复二进制与数据，
  启动旧版并 health 验证；备份失败即停并重启旧版；
  保留最新 3 份备份）

脚本修订（2026-12-27，二进制仍 0.4.3 不升版）：upgrade.sh
停服务时序与 health 端口两处按外部复审条件修订——备份/回滚
拷数据前先停进程并确认退出（init stop 后校验，残留进程
TERM→KILL 升级处理），health 端口从 `$DEST/env` 的
`TASKBOARD_PORT` 读取（未设才回退二进制默认 8931）。
- `env.example` — 与源码包 `.env.example` 同一份
- `watcher.mjs` — 与源码包 `watcher/watcher.mjs` 同一份
  （rpc 超时、state 原子写、日志轮转+脱敏）

源码包 `bridge-0.4.3-src.zip` 与本部署包同源：`deploy/upgrade.sh`、
`watcher/watcher.mjs`、`.env.example` 在两包中逐字节一致
（打包时做文件清单+哈希自检）。

## 0.4.3 变更（外部源码真审打回四处 + 顺手两项）
1. `addSteer` 返回副本，不再把盒内指针交给调用方——
   `checkSteer` 改 State 与调用方读返回值之间的数据竞态消除。
2. steer 盒超 256 任务：新任务的纠偏明确拒绝报错（不排队、
   不写日志），不再静默丢弃其它任务未 ack 的纠偏；
   `forget` 事件先落盘 fsync 再删内存，失败保留盒子并报错，
   杜绝重启复活。
3. `steer.log` 回放严格化：除断电撕裂的最后一行外，损坏行/
   未知 op/畸形 add/不可读一律拒绝启动（不再带病启动后被
   压缩抹掉未 ack 纠偏）；撕裂尾行启动时清理干净；
   `doctor` 只读预检，升级门禁先拦。
4. 种子派单权限可撤销：`TASKBOARD_DELEGATE_BRAIN=`（设了但
   为空）撤销种子矩阵行，未设保持种子行；`TASKBOARD_STEER_AGENTS=`
   同理撤销全部纠偏角色。
5. 顺手：agent token 最小长度 16（占位符/重复/过短拒绝启动，
   doctor 门禁先拦）；HTTP server 加 ReadHeaderTimeout/IdleTimeout/
   MaxHeaderBytes（不设 Read/Write 超时，保 wait_tasks 长轮询
   与文件传输）。

注意：若现网 token 短于 16 字符，doctor 门禁会拦下升级
（不替换、不停服），先轮换长 token 再升。若 steer.log 已损坏，
新版拒绝启动且 doctor 报错——先人工检查/隔离 steer.log。

写量预算不变：拒绝路径零写、forget 每任务至多一行日志、
回放清理至多一次压缩重写，均远低于 100MB/天。

## 部署（确认后）
1. 传部署包目录到路由器 /tmp/bridge-0.4.3/
2. 路由器上 `sh /tmp/bridge-0.4.3/upgrade.sh`
3. 看到 `Upgrade OK (0.4.3)` 即成功；桌面 watcher 替换重启
4. 删 /tmp/bridge-0.4.3

## 回滚
自动：doctor 或 health 失败自动恢复二进制与数据。手动：备份
目录见 upgrade 输出，停服务后把备份拷回再启动。账本格式与
0.4.2 兼容；steer.log 格式不变。
