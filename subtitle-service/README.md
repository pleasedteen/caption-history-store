# 剧场本地字幕存储服务

一套零外部依赖（仅 POSIX + C++17 标准库）的本地字幕存储与分发系统。
编辑席按批发布替换/撤下，两台提词终端按发布顺序确认接收；值班程序仅通过
服务公开指标区分“集中改稿导致的落后”和“终端持续停读”，并经公开接口批准
快照重建以回收旧历史。

## 进程构成（各自独立进程）

| 进程 | 源文件 | 职责 |
| --- | --- | --- |
| 服务 `service` | `src/service.cpp` | 持久化 WAL + 快照 + 各端游标，公开 TCP 接口 |
| 终端 `terminal` ×2 | `src/terminal.cpp` | 长轮询收批次、逐批 ACK、快照整版切换 |
| 编辑席 `editor` | `src/editor.cpp` | 确定性改稿脚本，记录写入延迟，导出期望整版 |
| 值班程序 `watchdog` | `src/watchdog.cpp` | 只读 `METRICS`，区分 HISTORY_GAP/BURST_LAG/STUCK，批准 REBUILD |
| 工具/核对 | `src/tool.cpp`, `src/verify.cpp` | 接口探针、目录计量、内容与顺序核对、缺批补交、参考整版 |
| 造册 | `src/seed.cpp` | 生成带中间缺批的旧库数据目录，供 `gap_replay.sh` 复现 |

## 一键验收

```bash
make                 # 或直接 ./run.sh（会自动编译）
./run.sh             # 80 秒内完成批准/未批准两轮同一轨迹重放
./restart_lag.sh     # 额外：SIGKILL 服务后从各端已确认游标续发
./gap_replay.sh      # 额外：旧库中间缺批 + 补交（含冲突整段拒绝），
                     #       以及“集中改稿落后”与“终端停读”的公开观测区分
```

`run.sh` 打印：值班诊断依据（含全部观测值）、每批写入延迟分位数、
持久化文件逻辑总量、两端字幕整版与编辑席参考版的逐条哈希核对、
快照切换前后的批次顺序。

## 自定接口（行帧 TCP，127.0.0.1，无第三方协议）

请求头为单行文本（空格分词、`\n` 结束），可选二进制请求体；
响应头 `OK ...` / `ERROR ...`，二进制响应体长度由头中 `LEN` 给出。

### 编辑席

- `WRITE BATCH <首序号> LEN <n>` + 体：一个或多个 `Batch` 帧。
  服务 fsync WAL 后才回 `OK BATCH <末序号> TIP <t> N <新提交数>`。
  重发已提交序号幂等；序号出现空洞直接 `ERROR SEQ_GAP`。
- `BACKFILL BATCH <首序号> LEN <n>` + 体：值班员补交覆盖缺口的一段原稿。
  先整体校验：区内每个服务已持有的批号，内容必须逐字节一致，否则整段拒绝
  （`ERROR CONFLICT RANGE a..b SEQ s`），不落任何一条；全部通过才把缺失批号
  追加进 WAL（`OK BACKFILL a..b ADDED k MISSING_FIRST s`）。补交为纯追加，
  不改动已收批次，因而不影响任何端已确认的游标。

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
- `CURSOR TERM <t>`：读回某端在服务侧持久化的确认游标（供诊断/核对）。
- `METRICS`：纯文本 key/value，以 `END` 结束（见下）。
- `STATE`：单行紧凑状态摘要；`PING` → `PONG`。

### 持久化文件（数据目录）

- `wal.log`：`u32 magic` 后接若干 `u32 长度 + Batch 帧`，每次写 fsync。
- `snap.bin`：`u32 magic | u64 批次 | Snapshot 帧`，整版原子替换。
- `cursors/t<id>`：`magic | u64 游标 | u8 模式 | u64 快照批次 | u64 最近轮询时间`，
  每次 ACK/POLL 原子 rename 落盘。

重启恢复顺序：加载快照 → 重放快照批次之后的 WAL → 载入各端游标。
`restart_lag.sh` 用 SIGKILL 验证该路径不依赖优雅退出。

## 值班程序的判据（只用公开指标）

`METRICS` 暴露：`tip_seq`、`write_rate_bytes_s`（滚动 1s）、
`retained_bytes`、`persisted_bytes`、每端 `cursor`、`mode`、
`last_poll_age_ms`、`lag_batches`、`lag_bytes`、`polls`、`acks`，
以及缺批观测：`snap_base_seq`、`history_missing`（缺批总数）、
`history_missing_first`（第一个缺号）、`history_missing_ranges`（全部缺失
批号区段，如 `40-60`）、`history_ranges`（已留存区段，如 `1-39,61-120`）。

- **HISTORY_GAP（旧库中间缺批）**：`history_missing > 0` 且某端仍积极轮询
  （`last_poll_age_ms < 1500ms`）却停在缺口前的批号（`cursor < tip`）。
  该端没停读，是它前面的原稿整段缺失，故不会自行推进；诊断行逐项打印缺批
  总数、首个缺号与全部缺失区段，供值班员据以决定补交。
- **BURST_LAG（保留历史）**：`write_rate_bytes_s >= 512 KiB/s`
  且两端 `cursor < tip`，同时两端 `last_poll_age_ms < 1500ms`
  （都在积极轮询，只是一时追不上）。
- **STUCK（持续停读，指名终端）**：某落后端 `last_poll_age_ms >= 1500ms`
  且连续 3 个采样游标不动（`flat_ticks`）。无论写入速率高低都成立，
  因为在线却不读、游标不进才是占用历史的根因；诊断行逐项打印观测值。
  判据只用公开指标，因此“停读推进不动”与“缺批补不上”可由轮询新鲜度区分：
  STUCK 的游标静止且轮询陈旧，HISTORY_GAP 的游标静止但轮询仍然新鲜。
- 值班员通过 stdin 下发 `APPROVE TERM n`，值班程序再调公开 `REBUILD`。
  未经批准不会发生任何历史释放；停读端恢复后仍收齐全部欠收批次
  （第一轮重放即验证此点）。

## 关键正确性约定

- 服务端发布与轮询都按**原批号**逐批推进：POLL 只交付紧接游标的下一号，
  遇到缺号即停（`N` 只含连续可交付部分），绝不把跨缺口的一段交给终端；
  补交一落盘即通过 `hist_gen` 唤醒正停在缺口上的轮询，使两端随后逐批补齐。
- 终端对重复批次幂等（ACK 在途时服务可能重发），只有真正跳号才重连对齐；
  ACK 为请求-应答同步，未确认不落本地游标推进的下一轮轮询。
- 补交为**整段原子**语义：任一所覆盖的已收批号内容冲突则整段拒绝，不产生
  半截状态；补交只追加、不覆盖，故不会移动任何端已确认的游标。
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
