# agent-bridge 0.4.6 升级包

## 内容
- `taskboard` — mipsle softfloat 静态二进制（-trimpath -ldflags="-s -w"）
  sha256: 见打包汇报（与源码包同源构建）
- `upgrade.sh` — 新二进制 doctor 门禁（只读）→ 停 board 并确认
  进程退出 → 备份（含 .bak2）→ 替换 → 启动 → health 检查
  version=0.4.6（端口读 env 的 `TASKBOARD_PORT`，不硬编码）→
  失败自动回滚（先杀新进程确认退出，再恢复二进制与数据，
  启动旧版并 health 验证；备份失败即停并重启旧版；
  保留最新 3 份备份）

upgrade.sh 时序（0.4.3 起）：备份/回滚拷数据前先停进程并确认
退出（init stop 后校验，残留进程 TERM→KILL 升级处理），health
端口从 `$DEST/env` 的 `TASKBOARD_PORT` 读取（未设才回退 8931）。
- `env.example` — 与源码包 `.env.example` 同一份
- `watcher.mjs` — 与源码包 `watcher/watcher.mjs` 同一份
  （rpc 超时、state 原子写、日志轮转+脱敏）

源码包 `bridge-0.4.6-src.zip` 与本部署包同源：`deploy/upgrade.sh`、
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
1. 传部署包目录到路由器 /tmp/bridge-0.4.6/
2. 路由器上 `sh /tmp/bridge-0.4.6/upgrade.sh`
3. 看到 `Upgrade OK (0.4.6)` 即成功；桌面 watcher 替换重启
4. 删 /tmp/bridge-0.4.6

## 回滚
自动：doctor 或 health 失败自动恢复二进制与数据。手动：备份
目录见 upgrade 输出，停服务后把备份拷回再启动。账本格式与
0.4.2 兼容；steer.log 格式不变。

## 0.4.6 变更（watcher Windows 硬伤 + 瞬时 CPU 熔断 + 小修）
1. watcher Windows spawn：去掉 shell:true（cmd 不转义，prompt
   含空格被拆参、steer_pending>0 可触发重定向）；exe 直 spawn，
   .cmd/.bat shim 经 cmd.exe /d /s /c + MSVC 规则逐参引用；
   超时 taskkill /T /F 杀整棵进程树，不再留孤儿 CLI。
2. 瞬时 CPU 熔断：传输中每秒采样 /proc/stat 全核 busy%
   （共享采样器，500ms 内复用），>85% 限速减半、>95% 暂停
   （env TASKBOARD_CPU_SLOW_PCT/PAUSE_PCT）；loadavg 熔断保留
   兜底。双核被多条大流打满时约 1 秒反应，不等 loadavg
   分钟级平均爬升。
3. 小修：randomHex 改 crypto/rand（失败即拒启，不再时间戳
   回退）；任务 ID 32→64 位 + 查重重试；heartbeat 续 lease
   saveDB 失败如实报 lease_renewed=false + lease_renew_error；
   blocked 禁 handoff（不再经 ack 复活绕 requeue 门）；
   doctor 补 MAX_ATTEMPTS/DEPTH/HOPS/REJECTS 与 CPU 熔断 env
   及数值校验；playbook verify 改口（推荐非强制）；版本残留
   清理、watcher 版本统一 0.4.6。

## 0.4.5 变更（外部审查真缺陷修复 + 并发/等待性能）
定位不变：可信 tailnet 家庭网络单操作者，不做多租户/ACL/HITL。
1. 文件并发：上传/下载信号量各 1→各 8（env
   TASKBOARD_UPLOAD_CONCURRENCY/TASKBOARD_DOWNLOAD_CONCURRENCY，
   1-32）；单条限速 LAN 100MB/s、tailnet 50MB/s（env 可调，
   负载熔断保留）；传输空闲 60s 超时释放槽位；429 不再烧
   一次性 URL（先抢信号量后消费 nonce），同 URL 可重试。
2. steer.log 上限自洽：压缩只在死事件占主导时（>256KiB 且
   >2x 存活集）执行，不再每 append 全量重写；启动拒启线
   4MiB→32MiB，高于合法上限约 19MB，合法积压不锁死启动。
3. FILE_SECRET：env 未设时自动生成随机 secret 持久化
   <data_dir>/file-secret（0600），删除 token 派生回退与假注释；
   现网 env 已确认已设（64 字符非占位），升级无感。备份数据
   目录时带上 file-secret。
4. legacy submit_receipt 不再是旁路：owner+fencing 必填、
   仅 claimed/working、done 转 in_review 走 creator 验收；
   submit_result 强制 result/evidence 非空。
5. wait_tasks 事件驱动唤醒（saveDB 广播 channel + 5s 安全
   tick），替代 700ms 全量重读+checksum 轮询；loadDB 未变更
   世代走缓存深拷贝，跳过读盘与校验和重算。
6. 文档诚实化：可信网络定位、creator acceptance、host 内建
   特权注明、Linux 构建声明、LICENSE 署名。

## 0.4.4 变更
- watcher 防复发：conhost --headless 宿主（避 WindowsTerminal
  整树终止 0xC000013A）、30 秒心跳文件+每分钟 guard 守护、
  轮询指数退避、runner 重启循环。见 watcher/README.md。
- 文档：双栈 DNS 劫持（IPv6:53 同规格重定向）、reviewer 角色
  纯 env 配置化。见 docs/playbook.md Operations notes。
