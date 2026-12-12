# LumenDB 运维手册（单写者 + fence/租约 部署）

这份文档只讲**部署与排障**，不讲实现。实现细节见 `architecture.md`，
验证方式见 `README.md` 的"怎么验证它真的能跑"。

先说清边界：LumenDB 现在的复制是"物理 WAL 流 + 多数派水位 + 可选同步复制"，
已有 prefix-checked `append_entries` MVP 和 leader 侧
`Replica.push_entries_to_peers()`（先跑一轮心跳拿 peer 前缀，再推下一批）；
`promote_with_quorum` 的心跳循环会把后者作为 push callback，每轮推一批。但它还
**没有 Raft 级日志协商**：分歧尾巴能按共同祖先截断，但没有日志回填、没有完整
commit index 协商。它适合“单写者 + 一个共享目录（fence/租约文件）”的部署，
不适合跨公网、跨不可靠文件系统的多写场景。

---

## 1. 部署前必须满足的四条

1. **同一时刻只有一个可写主库**。写并发由单写者事务模型保证；跨节点靠 fence 挡住。
2. **所有节点能看到同一个 fence 文件与租约文件**（同一台机器、挂载盘、或语义正确的
   共享卷）。放在 NFS/SMB 上要确认 `rename` 是原子的——本项目用的是
   `os.replace` + `fsync`。
3. **各节点时钟偏移 < `lease_ttl / 3`**。租约用墙钟比较 `expires_at`，偏移会直接
   缩小安全窗口。没有 NTP 的机器不要开租约。
4. **副本的 `replica.lsn` 目录可写**，主库数据目录独占锁可用（第二个进程打开会被拒）。

---

## 2. 首次拉起（顺序很重要）

```
# 1) 主库：先读槽位，再开库（保留点必须在恢复和自动 checkpoint 之前生效）
slot = read_slot(slot_path)                       # 可选的复制槽
db   = Database(path, wal_retain_lsn=slot)
# 2) 主库：装上 fence（旧主库靠它停写）
db   = Database(path, write_fence=PromotionFence(fence_path, "primary").assert_writable)
# 3) 副本：基准备份
Replica.bootstrap_from_server(host, port, replica_dir)
# 4) 副本：把自己的复制进度登记到仲裁节点（水位靠它算）
replica.attach_quorum(quorum_node)
```

`attach_quorum` 之后，副本每次 apply 推进都会 `observe_applied(lsn)`；leader 的
心跳响应会带上这个值，水位才能前进。**漏掉这一步 → 水位永远是 0 → 提升会被闸门
拒绝，同步复制会一直超时。**

---

## 3. 提升（failover）

### 3.1 手动提升

```python
replica.promote_with_quorum(
    quorum,                     # 候选自己的 QuorumNode
    fence_path=fence_path,      # 共享 fence：写下去旧主库立刻拒写
    lease_path=lease_path,      # 写租约：TTL 内约束旧主
    lease_ttl=10.0,
    lease_keeper_interval=None, # 默认自动用 ttl/3
    heartbeat_interval=0.5,     # 任期视图 + 水位推进
    sync_replication=True,      # 可选：多数派追上才回 COMMIT
    sync_timeout=2.0,
)
```

提升前会依次检查：多数派投票 → 候选 `last_lsn >= quorum_commit_lsn`（水位闸门）
→ 拿租约 → 写 fence → 切读写 → 起 keeper/心跳（可选装提交屏障）。提升后
`Replica` 会把本地空 WAL 的 `next_lsn` 接到已复制边界，避免新主库从 LSN 1
重新开始；旧版 `replica.lsn` 只有 applied LSN，提升前建议先做一次完整
bootstrap 或记录精确边界。

主库重启后要重新竞选提升时，必须走 `replica.close()` 再重新打开、再
`promote_with_quorum(...)`：`close()` 会把本地 WAL 进度写回 `replica.lsn`。
直接 `replica.db.close()` 会绕过这一步，重新竞选时把基准备份时的旧 LSN
拿去和水位闸门比较，被“候选落后”拒绝（有测试钉住这个坑）。

### 3.2 日志追加（手动/自动）

`append_entries` 不是独立的自动复制通道。需要手动让某个 peer 走日志追加
（而不是 WAL 流）时：

```python
quorum.heartbeat_round(primary.db.wal.last_lsn)  # 填 last_matches / last_match_terms
pushed = replica.push_entries_to_peers(quorum, max_entries=1000)
```

每次只推一批，返回每个 peer 实际推了多少条；遇到 `prefix_mismatch` 只更新
peer 的已知前缀，不会自动截断 leader 的尾巴。长期落后仍应用 WAL 流或
`rebase_from_server` 追上。推送成功后 peer 的新 `match_lsn` 会立刻计入
`quorum_commit_lsn`（不用等下一轮心跳），同步复制的屏障随之提前结束；
`quorum.status()` 里的 `peer_matches` / `peer_match_terms` 可以诊断每个
peer 的复制滞后。单个 peer 的 socket 超时或断连（`OSError` /
`StorageError`）按该 peer 的失败处理：写进 `last_push_rejections`、退避
2 秒、继续推后面的 peer，不会中断整轮，也不会把裸 `TimeoutError` 抛给
直接调用方。此时该 peer 不在 `pushed` 里，下一轮心跳会自动重试。

`promote_with_quorum(heartbeat_interval=...)` 启动的 `HeartbeatLoop` 会自动
把 `push_entries_to_peers` 挂在每轮心跳之后；每轮最多连续推
`max_batches_per_round` 批（默认 10 批，每批上限 1000 条），批次推完或
peer 追平即停，且所有推送都先过 `db.assert_writable()`，租约丢失/更高任期
后旧 leader 不会再推。没有完整 commit index 协商，所以不能把“副本收到”
直接当成“多数派已提交”。

### 3.3 自动提升

```python
ReplicationMonitor(
    replica, host, port,
    quorum=node, fence_path=fence, lease_path=lease,
    heartbeat_interval=0.5, max_failures=3,
).start()
```

监控器有显式状态机：`following / promoting / promoted / read_only / needs_attention`。
`lease_loss_stepdown=True` 时，租约丢失触发的 `step_down()` 会把状态扣回
`needs_attention`——**看到 `needs_attention` 就不要再往这个节点写**。

---

## 3.4 重试契约（应用侧先读这一节）

不要靠读源码猜"这个错能不能重试"。`lumendb.errors.RETRY_POLICY` 是**唯一声明处**，
`tests/unit/test_retry_contract.py` 会遍历全部异常类，新错误码没登记就红。

```python
from lumendb import retry_policy
try:
    db.execute_one(sql)
except Exception as exc:
    policy = retry_policy(exc)   # 四种之一
```

| 策略 | 含义 | 典型 SQLSTATE |
|---|---|---|
| `retry_transaction` | 事务已 abort，**整个事务重来** | `40001` 序列化失败、`40P01` 死锁、`55P03` 锁超时 |
| `recheck` | **结果未知**：先读一次确认，再决定是否重放 | `40003` 提交时多数派水位没追上 |
| `no_retry` | 确定性错误或需人工介入 | `23505/23502/23514/23503` 约束、`42xxx` 语句错误、`XX001/XX002` 数据损坏、`08xxx` 连接 |
| `retry_statement` | 只重放这一条语句（仅当错误发生在写入之前） | 当前没有内置错误用到，留给扩展 |

两条纪律：

1. **`40003` 绝不能当失败**：本地 COMMIT 记录已经 fsync，数据可能已生效；
   重放前必须先用同一幂等键读一次。
2. **约束类错误（23xxx）重试没有意义**：数据本身就是错的，重试只会得到同一个错；
   要修的是应用逻辑或数据。

## 4. 故障剧本

### 4.1 写语句报 `40001`（另一个事务正在写）

单写者模型下这是**正常背压**，不是错误：另一个事务持有写者锁。
处理：等它 COMMIT/ROLLBACK 后重试。持续出现说明有长事务（检查 `txns.active_xids`）。

### 4.2 写语句报 `40003`（CommitOutcomeUnknown）

只会在开了 `sync_replication` 时出现。含义是**结果未知**：

- 数据已经本地 fsync，可能已生效；
- 不要当成失败回滚，先 `SELECT` 确认，再决定是否重试（重试要幂等）；
- 大概率原因：副本掉线 / 心跳循环没跑 / 水位停滞。按 §5 的顺序查。

### 4.2b 开了异步提交后，"掉电丢了几条"怎么看

`--async-commit-ms N`（或 `Database(async_commit_interval_ms=N)`）是把持久性换成
吞吐：`COMMIT` 返回时事务**已经可见**，但它的 WAL 记录可能最多 N 毫秒之后才 fsync。

- **这不是故障**，是配置：掉电会丢掉"最后一次刷盘之后"的事务，且只丢尾部；
- 想确认某一刻"到底哪些是真落盘的"，看 `db.txns.durable_lsn`（最后一次成功
  fsync 覆盖到的 LSN），不要看 `last_lsn`；
- 有必须先落盘的检查点（比如发版前的迁移），调 `db.txns.flush_now()`；
- **与同步复制互斥**：`async_commit_interval_ms > 0` 且传了 `commit_barrier` 时
  构造直接 `NotSupportedError`。要"提升不丢已提交"就别开异步提交。
- **窗口不是内存上限**：待刷盘字节超过 8MiB 时，提交路径会当场同步刷一次
  （背压）；所以 fsync 卡住时的表现是"偶发的一次长延迟"，不是内存一路涨。

### 4.3 写语句报 "节点已被提升副本 fence"

旧主库发现了新主的 fence marker。它是**不可自动恢复**的：旧主库必须人工确认
拓扑、把数据目录当只读观察者或重新 bootstrap。不要删 marker 了事。

### 4.4 写语句报 "写租约已过期 / 没有有效写租约"

主库的租约 TTL 过了没人续。检查：

1. `LeaseKeeper` 是否在跑（`replica._lease_keeper` 非空）；
2. 给了 `lease_path` 但没给 `lease_keeper_interval` 时，默认会自动起 keeper；
   如果显式 `lease_keeper_auto=False`，那这就是预期的护栏；
3. 续租走 quorum 时（`lease_renew_with_quorum=True`），多数派心跳是否够数。

### 4.5 提升被拒："候选落后于多数派已提交水位"

副本没追上。先让它追平（`replicate_from_server` 循环到 `lag_lsn == 0`），
或做一次页级增量基准备份（`rebase_from_server`）。**不要绕过闸门**：
它挡的正是"提升落后副本导致丢已提交数据"。

### 4.6 提升被拒："多数派投票失败"

达不到 `majority`。查 `QuorumClient.status()` 看各节点的 `term` / `voted_for`；
常见原因是某节点任期更高（说明发生过一次未完成的选举），或网络不通。

---

## 4.8b schema 变了什么：目录版本差异与迁移脚本

发版前想知道“这两版之间 schema 到底差在哪”，或者要把一个库的 schema 迁到
另一个库的形状，不用连 SQL：

```bash
python -m lumendb diff --path /data/db                      # 默认上一版 → 当前版
python -m lumendb diff --path /data/db --from 12 --to HEAD  # 指定版本（HEAD = 当前版）
python -m lumendb diff --path /data/db --from 12 --migration > migrate.sql
python -m lumendb diff --path /data/db --from HEAD --to HEAD --fail-on-diff   # CI 漂移检查
```

差异只比 **DDL 形状**：ANALYZE / TRUNCATE / REINDEX 改写的页号与统计不算差异。
`--migration` 输出按依赖排序的可执行脚本（删视图 → 删约束/索引 → 删列 → 加列 →
改列 → 加约束/索引 → 删表（子表先删）→ 建表（父表先建）→ 重建视图）。做不到的
变更会输出 `-- 需要人工处理：...` 注释，需要复核的输出 `-- 需要人工确认：...`
（语句已经生成，例如类型转换可能需要 `USING`）——**先读注释再执行脚本**。

版本必须在可读窗口内（水位以下已被裁剪回收），否则直接报错，不会悄悄回退到
当前版。打开目录同样会先跑崩溃恢复（与 `check` 一致）。

---

## 4.9 崩溃/掉电之后：先跑完整性检查

```bash
python -m lumendb check --path /data/db     # 0=干净 1=有问题 2=打不开
```

检查本身不写库（只开一个只读事务），但**打开目录会先执行崩溃恢复**（与正常启动
一致，会写盘）——所以它告诉你的是"重启之后你会看到什么"，不是崩溃瞬间的原始字节。
要留证据，先把目录复制一份。它在报告里指名道姓：哪张表、哪个索引、哪一行。**先跑它再决定要不要让业务连上来**——行数对得上不代表页链没断、索引没漏、
空闲表没把活页登记成可复用。

报告里出现 `index.entry_missing` 的同时又出现 `fk.dangling`，通常意味着"有代码
路径绕过了执行器写堆"（例如迁移脚本直接写页），而不是崩溃恢复出错：恢复只会
把库带回某个已提交前缀。

除数据层外，它还查**目录自己**有没有断（`--deep` 会把版本窗口里每一版目录负载
都解压一遍）：

| 代码 | 含义 |
|---|---|
| `catalog.root_range` | 目录根、表 `root_page`/`last_page`、索引 `root_page` 越界 |
| `catalog.version_order` | 版本窗口里版本号不是严格递减 |
| `catalog.version_link` | 某版 `previous_root` 与下一版根页对不上 |
| `catalog.version_page` | 目录链里的页号越界或链读不出来 |
| `catalog.version_shared_page` | 两个版本的目录链共用同一个页 |
| `catalog.payload` | 目录负载解不出来（默认只解当前版，`--deep` 解整窗） |

`catalog.version_shared_page` 与 `freelist.live_page` 一样属于"继续写就可能把旧
内容盖到在用页上"：先备份目录，再决定是 `VACUUM` 修复还是从副本重建。

### 4.9b 掉电后目录指向了空闲页：根页回退

目录是"什么对象存在"的唯一来源，所以它的根指针必须和它引用的页一起持久。
两条写路径曾经留下窗口：

1. **释放旧根页太早**：目录保存出新链后立刻把旧根页写成 `FREE` 进空闲表，
   而 page 0 的根指针还停在内存里。掉电后 page 0 仍指旧根 → 打开库报
   `页 N 不是目录页（类型 0）`。现在 `_release_freed_pages` 会先把**新链与
   page 0** 刷下去，再交出旧页。
2. **结构性页没落盘**：目录已经写着"表根是页 2、索引根是页 3"，但这两页
   还只在缓冲池里；checkpoint 又会把 WAL 截掉，恢复没有字节可重放。
   现在事务提交返回后立即刷这几页（`txn.structure_pages`），语句返回时
   "目录说的根页"一定已经在文件里。

即使这两条都守住，历史数据里仍可能留下"最新一版目录引用了打不开的根页"
（loser 事务写的，条件 undo 又跳过了）。这种情况启动时不再直接失败：

```
python -m lumendb check --path /data/db      # 先看 fsck 报什么
```

启动会沿 `previous_root` 往回找**第一版根页页型都能用**的目录（表根必须是
堆页、索引根必须是 B+ 树页；`0` 表示空表/空索引，合法），选中后把 page 0
指过去并打一条 `目录根页 … 已回退 N 版` 的告警。判据只看页型不看内容——
内容对不对交给 fsck。回退意味着**丢掉最后若干次 DDL/DML 的结构变更**，
所以看到这条日志要当成"数据可能回退"来处理：先比对行数，再从副本或备份
补齐。

页写本身也改成"写完即交给操作系统"（`write` 之后立即 `flush`）：留在
Python 用户态缓冲里的页在掉电后既不是页、也没有可重放的证据，而模型与
真实进程崩溃都假设写出去的字节已经不在进程里。

### 4.9c 按时间回溯历史：账本 v2 的提交时刻

`AS OF SYSTEM TIME LSN n` 需要用户自己先 `SHOW COMMIT LOG` 找 LSN。从
2026-12-08 起可以直接写时间：

```sql
SHOW COMMIT LOG;                       -- 第三列 commit_time（UTC ISO-8601）
SHOW COMMIT LOG BETWEEN '<t1>' AND '<t2>';   -- 审计：这段时间里谁提交过
SELECT * FROM t AS OF SYSTEM TIME '2026-12-08 05:13:53.561188Z';
```

语义是"目标时刻**及以前最后一次提交**"，因此夹在两次提交之间不会读到后一次。
三个使用上的坑：

1. **时区**：不带时区的时间按 UTC 解释。写 `'2026-12-08 13:13'` 实际是北京时间
   的 21:13；要按本地时间查就带偏移（`'2026-12-08T13:13:53+08:00'`）。
2. **窗口**：早于账本最老已知提交会报错，并给出最早的 `LSN / 时间`；晚于最新
   提交则取最新提交。可读窗口仍由 `SHOW HISTORY WINDOW` 界定。
3. **升级**：账本从 v1 升到 v2 不需要迁移；v1 里的旧条目没有提交时刻，
   `SHOW COMMIT LOG` 显示 `unknown`，那段历史只能用 LSN 回溯。
4. **副本**：提交时刻写在 `COMMIT` 记录的 payload 里（8 字节微秒），副本按
   主库时刻登记并落进本地账本。所以副本上按时间回溯读到的是主库同一个提交点，
   重启后也保持；副本换主后新主继续单调递增，不会“时间跳回升级前”。

### 4.9d 自动保留最近 N 小时：`--retain-history`

历史读默认只承诺“最近一次 VACUUM 之后”。要让“最近 24 小时都能回溯”这类
承诺成立，必须让 VACUUM 别把窗口内的旧版本回收掉：

```bash
lumendb exec --path ./data --retain-history 24h \
  "INSERT INTO t VALUES (1,'a'); UPDATE t SET v='b' WHERE id=1; DELETE FROM t WHERE id=1; VACUUM t;"
```

同一条策略也能按语句用：

```sql
VACUUM t RETAIN INTERVAL '1 hour';   -- 只对这次 VACUUM 生效
```

执行器把截止点解析成提交 LSN（`现在 - 保留时长`），走保 RID 的在线回收：

- 截止点之后**创建**的版本一律保留——只在“截止点那一刻可见”的版本不够，
  “之后插入、之后又删除”的行同样要能读回；
- 截止点比账本最老的提交还早（刚建的库配了 30 天）→ 下界原地不动，什么都不回收；
- 截止点晚于最近提交（保留时长很短）→ 照旧推进到最新；
- `VACUUM FULL` 是显式 opt-out：它会把每行压成一条根元组，保留窗口随之作废。

代价：配置了保留策略后，VACUUM 不再做离线重排，历史窗口内的版本会持续占页；
在线路径的物理版本数还有 `--vacuum-online-max-versions` 上限，超限会失败关闭。

## 5. 排障顺序（水位为什么不前进）

1. 对每个仲裁节点调 `QuorumClient.status(host, port)`：
   - `match_lsn` 是否在推进？停在某个值 → 副本没在 apply；
   - `commit_lsn` 是水位结果，落后于 `match_lsn` 说明多数派没凑齐（有节点掉线）；
   - `last_heartbeat_from` 是否还是旧主？→ 旧主还在发心跳，说明它没意识到自己该停。
2. 副本侧看 `replica.lsn` 文件是否增长；不增长就看 `replicate_from_server` 是否报错
   （槽位被回收会报错，需要 `rebase_from_server`）。
3. 主库侧看 WAL 是否在涨（`wal.next_lsn`）——主库不写，水位当然不动。
4. 最后看租约文件 `expires_at` 与 fence marker 的 `promoted_node`。

---

## 6. 已知限制（交付时必须说明）

| 限制 | 影响 | 缓解 |
|---|---|---|
| 日志协商只有 MVP | `append_entries` 能做前缀检查并重放连续条目，`push_entries_to_peers` 可显式推一批，提升后的心跳循环也会自动推；逐条任期已持久化（`VoteState.log_terms`）、拼接点任期分歧与 WAL 缺口都会触发自愈，分歧尾巴按共同祖先截断（拿不到祖先才整库重建）；但没有完整 commit index；长期失联的旧 leader 复辟后仍可能写入"多数派没有"的记录 | 共享 fence + 租约；不要让旧主库重新可写 |
| 写并发度为 1 | 写事务串行；读不受影响 | 需要更高写并发要接行级锁（见 `architecture.md` §2.5） |
| 提升会丢掉主库未发送的尾段 | 未同步复制的写入可能丢失 | 开 `sync_replication`，或提升前确认 `lag_lsn == 0` |
| 租约用墙钟 | 时钟漂移缩小安全窗口 | 强制 NTP，偏移 < `ttl/3` |
| 旧 WAL 记录没有 CRC | 升级前写入的历史记录仍可能把介质位翻转当成合法记录 | 新写入记录自带 CRC32；完整记录校验失败会拒绝恢复而不是静默截尾 |
| 基准备份是全量拷贝 | 大库首次同步慢 | 页级增量备份（`rebase_from_server`） |
| witness 节点没有数据水位 | 只投票不带数据的 witness 没听过 leader 心跳时，`last_lsn=0`，会把票投给第一个候选——如果那是落后候选，它会带着旧数据当选；witness 的 `match_lsn` 恒为 0，**不计入**"多数派真正持有"的提交水位（`verified_commit_lsn` 只用 `match_lsn` 算，心跳与投票都如此） | witness 加入前必须让 leader 心跳先广播一轮水位；候选提升闸门 `candidate_lsn >= quorum_commit_lsn` 依赖心跳推进过的水位，水位为 0 的全新集群不受此限制 |
| 异步提交会丢最后 N 毫秒的已确认事务 | 掉电/RST 后这些事务消失（客户端已经拿到 COMMIT OK）；一致性不受影响，恢复结果一定是提交顺序的前缀 | 默认关闭；对持久性敏感就设 `async_commit_interval_ms=0`；与 `sync_replication` 互斥（构造期拒绝） |
| 异步提交 + 流式复制：副本可能比主库"更durable" | 主库流出去的是 WAL 缓冲而不只是已 fsync 的部分，所以故障切换后新主可能持有旧主本地已丢的提交（数据变多而非变少，一致性不受影响） | 把异步提交只用在单机/可丢窗口部署；需要"提升不丢已提交"就保持 `async_commit_interval_ms=0` 并开 `sync_replication`（两者构造期互斥） |
| 旧主库重启后双写 | 旧主库进程重启、裸 `Database(path)` 打开时不知道 fence/租约 marker 的存在，恢复写入即成双主 | 重启时必须带 `fence_path`/`lease_path`（打开即检；租约场景旧主库还要重新 `acquire` 才能恢复写） |
