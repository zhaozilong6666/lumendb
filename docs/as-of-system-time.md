# AS OF SYSTEM TIME：设计与已交付边界

`AS OF SYSTEM TIME LSN n` 已经接到 SQL 表面。它不是“无限历史”：可读窗口是
`[max(structural_floor_lsn, ledger_floor_lsn), latest_commit_lsn]`，超出窗口
必须报错，不会静默退化成当前读。

```sql
SHOW HISTORY WINDOW;
SELECT * FROM t AS OF SYSTEM TIME LSN 123456;
SELECT * FROM t FOR SYSTEM_TIME AS OF '2026-12-08 05:13:53Z';   -- SQL:2011 写法
EXPLAIN SELECT * FROM t AS OF SYSTEM TIME LSN 123456;
VACUUM t RETAIN TIME '2026-12-08 05:13:53Z';                    -- 按时间保留历史
```

`SHOW HISTORY WINDOW` 输出 `checkpoint_lsn / floor_lsn / latest_commit_lsn / commits / `
`earliest_commit_time / latest_commit_time`。`latest_commit_lsn` 在账本为空时为 `NULL`；
两个时间列是 UTC 的 ISO-8601，账本里没有提交时刻时显示 `unknown`。

## 已交付的 P0 / P1 / P3 切片

### 提交账本

- `TransactionManager` 维护 `xid -> COMMIT LSN`，只在事务真正标记 `COMMITTED`
  后登记；回滚、未提交事务不进入账本。
- 账本跨 checkpoint 持久化到数据目录的 `commit-ledger.bin`：定长二进制、
  `os.replace` 原子重写、fsync 文件与目录。默认保留最近
  `commit_ledger_max_entries=100000` 条提交。
- checkpoint 的顺序是“先写账本，再推进元数据页里的 `checkpoint_lsn`，最后
  裁 WAL”。账本写入失败时 checkpoint 不推进，WAL 也不裁剪，恢复仍能重建。
- 重开时把持久账本与 WAL 中所有 COMMIT 记录按 LSN 合并；不再只收
  `checkpoint_lsn` 之后的记录，避免“元数据已推进、WAL 尚未裁剪”时丢提交。
- `SHOW COMMIT LOG [LIMIT n]` 暴露 `xid / commit_lsn`，按 LSN 升序，供用户
  选目标点；checkpoint 不再把它清空。

### 历史可见性

- `HeapFile.scan_at(..., assume_committed_before=..., strict_unknown_xmax=...)`
  按提交 LSN 截止点判断版本，不伪造 `Transaction`；默认 `scan` 路径不变。
- 目标点之前提交的 `xmin` 可见；目标点之后才提交的 `xmax` 不会提前隐藏旧行。
- 账本最老 LSN 之前的 `xmin` 视为“水位前已提交”：该物理版本仍留在堆里，
  且目标点不早于水位；只要 `xmax` 没有在水位后提交，它在目标点就应可见。
- 非零 `xmax` 不在账本、也没有已知结局时，SQL 路径严格报错，不猜“未提交”，
  避免复活已经删除的旧版本。持久账本覆盖 checkpoint 之前的删除后，这个
  报错窗口只剩“目标点早于账本保留窗口”的情况。

### SQL 表面

- 语法接受两种目标点：`LSN <非负整数>`，或时间字面量 `'YYYY-MM-DD[ HH:MM:SS[.ffffff]][Z|+08:00]'`。
  时间字面量在**绑定阶段**解析成提交 LSN：同一查询里的多张表只解析一次，
  因此 JOIN 不会出现“一张表停在旧提交、另一张停在新提交”。
- 基表顺序扫描与索引扫描都支持：索引项只提供候选根 RID，`HeapFile.get_at`
  从根沿版本链找到目标点可见的版本，再按该版本的键复核索引条件。索引里的
  旧键项是历史候选，不会因为当前键已改走而直接返回。
- 索引重建（`CREATE INDEX` / `REINDEX`）会推进结构下界，丢掉更早的旧键项；
  因此索引历史读与堆表历史读共享同一个可读窗口。
- 同一查询内所有 `AS OF` 数据源必须停在同一个 LSN；JOIN、CTE、派生表、标量
  子查询共用目标点集合，出现多个目标直接报 `BinderError`。
- `AS OF` 只能直接作用于基表；视图、CTE、派生表作为数据源时拒绝，视图定义里也不允许
  藏 `AS OF`。
- 显式事务内拒绝 `AS OF`，避免和事务自己的快照混在一起。
- 只允许独立的只读 `SELECT` / `EXPLAIN`；`INSERT ... SELECT`、`CREATE TABLE AS
  SELECT` 等写语句里出现 `AS OF` 直接报 `NotSupportedError`，不把历史行当作
  当前写入输入。
- `EXPLAIN` 的 `SeqScan` / `IndexScan` 都会带目标点：写 LSN 时是
  `[AS OF LSN n]`，写时间时是 `[AS OF '2026-12-08 05:13:53Z' -> LSN n]`；
  索引计划只说明候选入口，历史版本仍要回堆解析。

### 历史窗口

`floor_lsn = max(structural_floor_lsn, ledger_floor_lsn)`：

- `structural_floor_lsn` 是 VACUUM / DDL 开始前的 WAL 位置，持久化在元数据
  页 `history_floor` 字段（offset 48）。推进发生在任何页回收或 schema 变更
  之前，崩溃重启后不会放宽。
- `ledger_floor_lsn` 是持久提交账本里最老一条提交的 LSN。账本保留窗口裁短
  时它会抬高；首次把 WAL 中的旧提交写入账本时它会降低。
- checkpoint 不再推进下界：它只落盘和裁 WAL，旧版本仍在页里，提交账本也已
  持久化。因此目标点可以落在 checkpoint 之前，只要不早于上述两个下界。
- 默认 VACUUM 推进结构下界：开始回收旧版本之前的点不再保证能读回。
- `VACUUM [table] RETAIN LSN n` 是显式保留水位：强制走保 RID 的在线回收，
  额外保留在 `n` 仍可见的版本，结构下界只推进到 `n`。目标必须落在
  `[floor_lsn, latest_commit_lsn]` 内；VACUUM 结束后仍可 `AS OF ... LSN n`。
  这是“保留一个目标点”，不是自动保留最近 N 小时/N 条。
- DDL 推进结构下界：当前 schema 不能安全解码 DDL 之前的旧页。于是所有被
  允许的目标点都在最近 DDL 之后，基表列布局与当前 schema 一致；不需要
  历史 schema 解码。
- 文件级回收只释放"当前结构不再引用"的页：离线 VACUUM 的链尾空页、旧索引
  树页、普通 DML 的旧目录中间根。schema 版本链默认保留最近 1000 个版本给
  `SHOW CATALOG VERSIONS` / `table_at` 回溯，更老版本的目录页在写入新版本时
  裁剪回收，因此时间定位不会早于保留窗口底部；目录负载超过 4KB 时以 zlib
  压缩页存储，读取时透明解压，不影响版本链与水位语义。AS OF 数据扫描不读
  旧索引根，只把索引当候选入口再回堆按 LSN 判可见性。
- 目标点早于下界报 `BinderError`；晚于 `latest_commit_lsn` 也报 `BinderError`。

## 仍未交付

### P0 剩余风险

持久账本解决了“checkpoint 后提交历史消失”，但它仍是**有界保留**：超过
`commit_ledger_max_entries` 的更老提交会被裁掉，目标点随之下界抬高。

基准备份、页级增量基准备份和副本 WAL 应用都已携带/维护账本：主库备份流
把 `commit-ledger.bin` 作为独立分块发送，客户端整包 CRC 校验后原子落盘；
副本每应用到一个 `COMMIT` 记录，就把该记录的 LSN 登记为提交点并重写账本
（不需要等副本自己 checkpoint）。因此副本侧的 `SHOW COMMIT LOG` 与 AS OF
不再依赖主库 WAL 窗口，也不再只覆盖基准备份时的那一段历史。

### P2 保留水位（显式目标点 + 时长自动保留）

VACUUM 默认会推进结构下界；`VACUUM ... RETAIN LSN n` 可以把一个目标点
保留下来。按条数/小时的**自动**策略也已落地：`Database(path,
history_retention_us=...)` 或 CLI `--retain-history 24h/7d` 打开后，VACUUM
不再推进到最新，而是把下界停在“现在 - 保留时长”对应的提交点。判据是区间
而不是单点：截止点之后创建的版本也会保留（否则“截止点之后插入、之后又删除”
的行会在下一次 VACUUM 被当成死版本清掉）。代价是表上再也走不了离线重排
（离线 VACUUM 会把每行压成一条根元组），历史窗口内的磁盘占用随版本数增长；
`VACUUM FULL` 是显式 opt-out，会重置保留窗口。一次性版本写成
`VACUUM t RETAIN INTERVAL '1 hour'`，与库级策略共用同一套区间判据和时长解析
（`lumendb/sql/duration.py`，CLI 的 `--retain-history` 也用它）。

### P1 剩余面

- 索引历史读是“索引候选 + 回堆解析”，没有覆盖索引或索引-only 历史扫描；
  索引重建会推进结构下界，丢掉更早的旧键项。
- JOIN 已强制同一目标点，但还没有“查询级共享快照对象”；每个 Scan 各自调用
  `scan_at`，目标点相同即可。
- 不承诺超出账本保留窗口的完整历史，也不承诺历史 schema 解码。
- 写入、DDL、序列/自增回滚、外部副作用的时间倒流都不支持。

## 验收现状

`tests/unit/test_as_of.py` 覆盖：

- INSERT / UPDATE / DELETE 三个提交点的读数；
- checkpoint 前后都能读历史，目标点可以早于 checkpoint；
- checkpoint 之前删除、未 VACUUM 的旧版本，重开后由持久账本正确判为不可见；
- VACUUM / DDL 推进的结构下界跨重启仍然生效；
- `VACUUM ... RETAIN LSN n` 保留目标点版本，目标越界报错，重开后仍可读；
- 等值/范围索引扫描在目标点解析旧版本，旧键项不会混入；删除后仍可点查；
- `CREATE INDEX` / `REINDEX` 推进下界，索引重建前的目标点明确拒绝；
- `EXPLAIN` 的 SeqScan / IndexScan 都标注 AS OF 目标；
- 早于 floor、晚于 latest、显式事务、视图数据源、时间字面量的稳定报错；
- JOIN / 子查询的多目标点拒绝；
- 基准备份携带账本后，副本可读基准备份之前的提交点；页级增量重建会刷新
  账本；副本应用新 `COMMIT` 后 AS OF 目标点可立即使用，且账本已落盘。

`tests/unit/test_commit_log.py` 与 `tests/unit/test_commit_ledger.py` 覆盖
账本跨 checkpoint、重开、保留窗口裁剪、文件损坏和 checkpoint 写入失败保护。

全量基线见 [`docs/roadmap.md`](roadmap.md)。

### 时间字面量（2026-12-08 起）

提交时刻在 `TransactionManager` 里强制**严格递增**：墙钟回拨（NTP 校正、虚拟机
快照恢复）时记 `max(now, 上一条 + 1µs)`。这样“LSN 升序”与“时间升序”是同一个
顺序，按时间查可以用二分（`bisect_right`），不必线性扫 100k 条账本。

账本里若夹着**没有提交时刻**的条目（v1 旧条目、主库升级前写进 WAL 的 COMMIT），
目标时刻与答案之间出现这种洞时明确报 `BinderError`，而不是跳过去猜一个 LSN——
跳过会把洞后面的提交当成“还没发生”，读出一个偏旧但看起来正常的结果。

副本不再产生这种洞：提交时刻随 `COMMIT` 记录的 payload（8 字节微秒）一起复制，
副本应用时按主库的时刻登记，本地账本也用 `commit_log_with_time()` 重写，重启后
仍在。因此副本上的 `AS OF SYSTEM TIME '<t>'` 与主库停在同一个提交点（
`tests/unit/test_as_of_replica.py` 钉住主库/副本同一时刻的行集相等）。

账本从 v2 起每条记录多一个 `commit_time`（微秒，epoch UTC）。时间字面量的
语义是**目标时刻及以前最后一次提交**，与 `LSN n` 完全等价：

```sql
SHOW COMMIT LOG;                                -- 第三列 commit_time 可直接用
SHOW COMMIT LOG BETWEEN '<t1>' AND '<t2>';      -- 只查这段时间内的提交（审计用）
SELECT * FROM t AS OF SYSTEM TIME '2026-12-08 05:13:53.561188Z';
SELECT * FROM t AS OF SYSTEM TIME '2026-12-08T13:13:53+08:00';
```

- 不带时区的字面量一律按 **UTC** 解释：数据库没有会话时区概念，固定 UTC 才能
  让同一条 SQL 在不同机器上读到同一个历史点。
- 目标早于账本里最老的已知提交 → `BinderError`，提示最早的
  `LSN / 时间`，不猜一个 LSN。
- 目标晚于最新提交 → 取最新提交（此后没有新提交，状态不变）。
- 账本里一条带时间的记录都没有（全新库、或全部是 v1 条目）→ 明确报
  “提交账本里没有提交时间”，提示改用 `LSN n`。
- v1 账本仍然可读：旧条目时间按 0 记（`SHOW COMMIT LOG` 显示 `unknown`），
  新提交开始带时间。**升级不需要迁移动作**；只是升级前产生的那段历史不能
  按时间回溯。

## 后续设计问题

1. 账本保留默认多长？当前按条数（100000）；按 LSN 距离或小时更贴近“历史
   窗口”的语义，但需要同时考虑写入速率。
2. ~~是否允许 `AS OF SYSTEM TIME '...'`~~ 已实现（2026-12-08）：账本 v2 记录
   提交时刻，时间字面量在绑定阶段映射成“目标时刻及以前最后一次提交”的 LSN。
   内部仍以 LSN 为准；时钟回拨只会让“同一时间”落到更早的提交点，不会跳过
   提交。**跨机器时钟偏差**也已消掉：时间由主库写 COMMIT 时定，副本原样接收，
   不再各记一份；副本换主后，新主从账本里的最大时刻继续严格递增。
3. 索引历史读已落地为“候选 + 回堆解析”；要不要进一步做覆盖索引的历史
   索引-only 扫描，需要单独保留历史键值或可见性元数据。
4. 账本进入备份链路后，副本每次应用 `COMMIT` 都会重写账本；高频复制下每
   批写入成本是否需要用追加段或延迟合并优化，需要按复制吞吐量评估。
