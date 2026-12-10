# 剧场本地字幕存储服务

一套零外部依赖（仅 POSIX + C++17 标准库）的本地字幕存储与分发系统。
编辑席按批发布替换/撤下，两台提词终端按发布顺序确认接收；值班程序仅通过
服务公开指标区分“集中改稿导致的落后”和“终端持续停读”，并经公开接口批准
快照重建以回收旧历史。

在此基础上，本仓库还实现了**提词终端的备用收稿线路**：服务同时监听主、备
两个收稿端点，每台终端常态维护一条只跑心跳的备用线（平时不传字幕正文）；
值班程序依据公开观测值把“仍在缓慢收稿”判为 `SLOW_DRAIN`、把“连接仍在但
已停止收稿”判为 `STUCK` 并指名终端；值班员只对停滞端下发换线，终端即从
当前画面（原游标）逐批顺序追平，旧线即使永久不恢复也不影响追赶，全程不
重启服务或任何一端。`./backup_line.sh` 在两条线均注入 120 ms 往返延迟的
条件下复验全部数值指标。

## 进程构成（各自独立进程）

| 进程 | 源文件 | 职责 |
| --- | --- | --- |
| 服务 `service` | `src/service.cpp` | 持久化 WAL + 快照 + 各端游标，**主/备双监听端口**，公开 TCP 接口 |
| 终端 `terminal` ×2 | `src/terminal.cpp` | 长轮询收批次、逐批 ACK、快照整版切换、**备用线心跳与换线** |
| 编辑席 `editor` | `src/editor.cpp` | 确定性改稿脚本，记录写入延迟，导出期望整版 |
| 值班程序 `watchdog` | `src/watchdog.cpp` | 只读 `METRICS`，逐端判 `SLOW_DRAIN`/`STUCK`，批准 REBUILD 或下发 LINE SWITCH |
| 线路代理 `lineproxy` | `src/proxy.cpp` | 逐线注入单向延迟（默认 60 ms ⇒ RTT 120 ms），可 `FREEZE` 制造“连接在、不收稿” |
| 工具/核对 | `src/tool.cpp`, `src/verify.cpp` | 接口探针、目录计量、内容与顺序核对 |

## 一键验收

```bash
make                 # 或直接 ./run.sh（会自动编译所需二进制）
./run.sh             # 80 秒内完成批准/未批准两轮同一轨迹重放（实测约 58 s，16 项全过）
./restart_lag.sh     # 额外：SIGKILL 服务后从各端已确认游标续发
./backup_line.sh     # 备用收稿线路专项：120 ms RTT 双线 + 64 批欠账换线，32 项断言
```

`run.sh` 打印：值班诊断依据（含全部观测值）、每批写入延迟分位数、
持久化文件逻辑总量、两端字幕整版与编辑席参考版的逐条哈希核对、
快照切换前后的批次顺序。

`backup_line.sh` 打印：备用线平时零正文字节的计数证据、`SLOW_DRAIN` 与
`STUCK` 的逐端观测行、**发起换线到显示发起时尾批的实测毫秒数（限值
2000）**、换线后整版哈希与 `1..N` 严格顺序（无快照跳号）、每笔写入延迟
（限值 1000 ms）、服务与两端 PID 全程不变、各线流量归属。换线控制面可用
`SW_VIA=ctrl ./backup_line.sh` 改走终端控制口 `SWITCH_LINE` 复验
（两种路径实测换线到尾批约 0.18–0.46 s）。

## 自定接口（行帧 TCP，127.0.0.1，无第三方协议）

请求头为单行文本（空格分词、`\n` 结束），可选二进制请求体；
响应头 `OK ...` / `ERROR ...`，二进制响应体长度由头中 `LEN` 给出。

### 编辑席

- `WRITE BATCH <首序号> LEN <n>` + 体：一个或多个 `Batch` 帧。
  服务 fsync WAL 后才回 `OK BATCH <末序号> TIP <t> N <新提交数>`。
  重发已提交序号幂等；序号出现空洞直接 `ERROR SEQ_GAP`。

### 终端

- `POLL TERM <t> CURSOR <c> MAX <字节>`：长轮询（100ms），
  回 `OK TIP <t> N <k> LEN <n>` + 按发布顺序排列的 k 个 `Batch` 帧。
- `ACK TERM <t> CURSOR <c>`：同步确认，游标原子写盘后才回 OK。
- `SNAP TERM <t>`：重建模式下下载整版快照，回 `OK SNAP <批次> LEN <n>`
  + `Snapshot` 帧；下载完成瞬间终端原子切版并把游标置为快照批次。
- 重建未就绪时 POLL 回 `OK REBUILD_PENDING` / `OK SNAP_READY`。

### 值班程序 / 运维

- `REBUILD TERM <t>`：批准重建。目标端进入 PENDING，压缩线程在其余
  正常端全部追平后，写出整版快照并把 WAL 裁剪到快照批次之后。
- `METRICS`：纯文本 key/value，以 `END` 结束（见下）。
- `STATE`：单行紧凑状态摘要；`PING` → `PONG`。

### 备用收稿线路（BACKUP LINE）

服务以同一进程监听两个端点（共享 WAL/看板/游标与全部状态）：

- 主收稿线：`service --port P`（旧接口，行为完全不变）。
- 备用收稿线：`service --port P --backup-port B`；两个监听口都接受完整的
  `POLL/ACK/SNAP/...` 协议，请求按到达监听口打上 `primary/backup` 归属。

终端以 `terminal --id T --port P_primary_line --backup-port B_backup_line
--ctrl C` 启动后：

1. **主线**：原有 worker 在主线上长轮询收稿、逐批 ACK。
2. **备线常驻**：独立线程在备用线上维持一条长连接，每约 100–200 ms 发一次
   `BACKUP HELLO TERM <t> CURSOR <c>`，服务回
   `OK BACKUP TERM <t> BEAT <n> SWITCH <0|1> TIP <tip> CURSOR <c>
   LINE <primary|backup>`。该通道只有几十字节的控制帧，**备用线在换线前
   不传输任何 Batch/Snapshot 正文**（`termN_backup_batch_bytes=0` 可证）。
3. **换线（两种等价控制面，均只影响指名终端）**：
   - 值班程序控制台 `SWITCH LINE TERM <n>` → watchdog 调公开接口
     `LINE SWITCH TERM <n> [LINE backup]` → 服务置 `termN_switch_req=1`
     并记录 `switch_age_ms`；下一次备线心跳的 `SWITCH=1` 会触发终端换线。
   - 值班/演练直接对终端控制口发 `SWITCH_LINE backup`（`tool ctrl C
     SWITCH_LINE backup`，或 `tool switch-line P T backup` 直调服务）。
4. **换线执行**：终端把 `want_line` 置为 backup 并 `shutdown()` 旧主数据
   套接字（强制唤醒可能正阻塞在死线上的读），worker 在同一把看板锁之外
   完成连接归属切换：在备用口建立新数据连接，从**本地原游标**（即当前画面
   对应的批次）继续 `POLL`，按发布顺序逐批应用、逐批 ACK；不做快照、不跳号、
   不重启进程。服务在该端首个备用线 `POLL` 上清除 `switch_req`、
   `termN_line=1`、`termN_switches++`。旧主线连接随后自然关闭；即使旧线
   代理一直 `FREEZE` 不恢复，追赶也不受影响。
5. 终端控制口另支持 `STALL` / `UNSTALL`：保持进程与套接字打开但停止轮询，
   用于在无代理时复现“连接仍在、停止收稿”。`STATE` 新增 `LINE/WANT/
   STALLED/LINE_SWITCHES/BACKUP_PORT/BACKUP_BEAT_AGE_MS/BACKUP_BEATS`。

线路物理时延与故障由 `src/proxy.cpp` 的 `lineproxy` 注入：
`lineproxy --listen L --upstream-port U --delay-ms 60 --ctrl C`
按块打时间戳延迟转发（请求/应答往返 ≈ 120 ms，且不会对大响应逐块叠加延迟）；
控制口 `STATUS/FREEZE/THAW/PING` 可在**保持两端 TCP 连接**的前提下停止
转发，精确复现“连接仍在但线路不再交付”。`backup_line.sh` 为每条线各放
一个代理（T1 主线 P1、T2 主线 P2 可冻结、共用备线 PB）。

### 持久化文件（数据目录）

- `wal.log`：`u32 magic` 后接若干 `u32 长度 + Batch 帧`，每次写 fsync。
- `snap.bin`：`u32 magic | u64 批次 | Snapshot 帧`，整版原子替换。
- `cursors/t<id>`：`magic | u64 游标 | u8 模式 | u64 快照批次 | u64 最近轮询时间`，
  每次 ACK/POLL 原子 rename 落盘。

重启恢复顺序：加载快照 → 重放快照批次之后的 WAL → 载入各端游标。
`restart_lag.sh` 用 SIGKILL 验证该路径不依赖优雅退出。

## 值班程序的判据（只用公开指标）

`METRICS` 暴露：`tip_seq`、`write_rate_bytes_s`（滚动 1s）、
`retained_bytes`、`persisted_bytes`、`primary_port/backup_port`、每端
`cursor`、`mode`、`last_poll_age_ms`（任一数据线上的最近 POLL/ACK）、
`primary_poll_age_ms`、`backup_data_age_ms`、`backup_beat_age_ms`、
`line`（0=primary/1=backup，最近数据活动所在线）、`switch_req/switch_age_ms/
switches`、`primary_conns/backup_conns`（在服务端登记的存活连接数）、
`lag_batches`、`lag_bytes`、`polls`、`acks`，以及分线计数
`primary_polls/backup_polls/primary_acks/backup_acks/
primary_batch_frames/primary_batch_bytes/backup_batch_frames/
backup_batch_bytes/backup_beats`。

- **SLOW_DRAIN（仍在缓慢收稿，逐端 `TERM_DIAG`）**：某落后端
  `last_poll_age_ms < 1500ms`（数据轮询新鲜）且最近 5 个采样内游标至少
  前进过一次（`cursor_delta>0` / `recent_move=1`，`flat_ticks<3`）。
  120 ms RTT 下聚合 POLL 每轮可取回全部已发布批次，正常端在连续改稿结束时
  仅落后 1–2 批（脚本限值 8），观测行逐项打印游标增量、轮询年龄、所在线。
- **STUCK（持续停读，指名终端）**：某落后端 `last_poll_age_ms >= 1500ms`
  且连续 3 个采样游标不动（`flat_ticks`）；新观测同时给出
  `primary_conn_count=1`——服务端仍登记着该端主线路连接，即“连接仍在但
  已停止收稿”。无论写入速率高低都成立，因为在线却不读、游标不进才是占用
  历史的根因；诊断行逐项打印全部观测值。
- **BURST_LAG（保留历史，旧聚合判据保留）**：`write_rate_bytes_s >=
  512 KiB/s` 且两端 `cursor < tip`，同时两端 `last_poll_age_ms < 1500ms`
  （都在积极轮询，只是一时追不上）。
- 值班员通过 stdin 下发 `APPROVE TERM n`，值班程序再调公开 `REBUILD`；
  或下发 `SWITCH LINE TERM n`，值班程序调公开 `LINE SWITCH` 只为该端换线。
  未经批准不会发生任何历史释放；未换线/未重建的停读端恢复后仍收齐全部
  欠收批次（第一轮重放即验证此点）。
- `backup_line.sh` 的实测（默认参数，容器内、双线各注入 60 ms 单向延迟）：
  64 批欠账、双线 RTT 120 ms 时，从写入换线命令到 T2 本地游标显示换线发起时
  尾批（seq 88）为 **约 0.37–0.46 s**（`SW_VIA=ctrl` 直控路径约 0.18–0.19 s），
  远低于 2 s 上限；104 笔写入延迟 p50≈1 ms、最大约 0.14 s（与其它验收套
  件并发时），全部 <1 s；服务与两端 PID 全程不变。脚本连续多次运行结果
  稳定（默认路径 32 项、ctrl 路径 33 项断言全过）。

## 关键正确性约定

- 终端对重复批次幂等（ACK 在途时服务可能重发），只有真正跳号才重连对齐；
  ACK 为请求-应答同步，未确认不落本地游标推进的下一轮轮询。
- 快照下载期间终端继续显示旧整版；切换在锁内一次 swap 完成，
  同时把切换瞬间整版冻结到 `<events>.switchdump` 作为核对证据。
- 快照标签批次之后的改动继续逐批接续；另一端始终从原确认位置顺序接收，
  包括批准时它尚欠的批次。
- 替换载荷由种子化 xorshift 生成，确定性且不可压缩（gzip 比 ≈1.000）。

## 规模与性能（实测，见 run.sh 报告）

- 512 条 × 4 KiB；停读窗口累积发布约 57–61 MiB（>48 MiB 要求）。
- 每 50ms 一批、每批 32 条；单批写入 p99 约 20ms、最大 <200ms，
  全部远低于 1s 上限。
- 批准轮在写入暂停、正常端追平、目标端仍停读时，持久化文件逻辑总量
  在约 0.2–0.5s 内从约 59 MiB 降到约 2.1 MiB（限值 12 MiB / 3s）。
