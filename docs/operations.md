# LumenDB 运维手册（单写者 + fence/租约 部署）

这份文档只讲**部署与排障**，不讲实现。实现细节见 `architecture.md`，
验证方式见 `README.md` 的"怎么验证它真的能跑"。

先说清边界：LumenDB 现在的复制是"物理 WAL 流 + 多数派水位 + 可选同步复制"，
已有 prefix-checked `append_entries` MVP 和 leader 侧
`Replica.push_entries_to_peers()`（先跑一轮心跳拿 peer 前缀，再推下一批）；
`promote_with_quorum` 的心跳循环会把后者作为 push callback，每轮推一批。但它还
**没有 Raft 级日志协商**：没有分歧尾巴截断、逐条 per-entry term，也没有完整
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

## 6. 单机结构自检（`lumendb check`）

复制层的排障看水位，单机层的排障看结构。`lumendb check` 以只读方式打开数据
目录，检查五件事，写完不动文件：

| 检查项 | 内容 | 常见失败码 |
|---|---|---|
| `file` | 文件页数、page 0 里的目录根页是否在范围内 | `file.empty`、`catalog.root` |
| `catalog-chain` | 版本窗口里版本号严格递减、`previous_root` 与下一版对得上、链内页号在范围内、不同版本不共用页 | `catalog.version.order` / `link` / `page` / `shared_page` |
| `catalog-payload` | 负载能不能解出来（默认只解当前版，`--deep` 解整窗） | `catalog.payload` |
| `table-roots` | 每张表/每个索引的 `root_page`、`last_page` 要么是 `INVALID_PAGE_ID`，要么在文件范围内 | `table.page`、`index.page` |
| `free-list` | 空闲页不越界、不重复，且不与目录链、表/索引根页重叠 | `free.range` / `duplicate` / `catalog` / `live` |

```bash
python -m lumendb check --path lumendb_data            # 人读
python -m lumendb check --path lumendb_data --json     # 脚本读（失败也返回报告）
python -m lumendb check --path lumendb_data --deep     # 解整窗负载，查压缩页损坏
```

退出码：`0` 通过、`1` 有失败项、`2` 目录不存在或打不开。默认路径只读链头与
空闲表，一千张表、一千版目录的库约 0.6s；`--deep` 会把窗口里每一版负载都
解压，代价与版本数×表数成正比。

看到失败码先别写库：`free.live` 说明空闲表里有页仍被表/索引当根页用，
`catalog.version.shared_page` 说明两版目录链共用页（裁剪或搬迁发重过页），
两者继续写都可能把旧内容盖到在用页上。先 `lumendb storage` 看空间账、
备份目录，再决定是 `VACUUM` 修复还是从副本重建。

---

## 7. 已知限制（交付时必须说明）

| 限制 | 影响 | 缓解 |
|---|---|---|
| 日志协商只有 MVP | `append_entries` 能做前缀检查并重放连续条目，`push_entries_to_peers` 可显式推一批，提升后的心跳循环也会自动推；逐条任期已持久化（`VoteState.log_terms`）、拼接点任期分歧与 WAL 缺口都会触发自动重建；但不截断分歧尾巴、没有完整 commit index；长期失联的旧 leader 复辟后仍可能写入"多数派没有"的记录 | 共享 fence + 租约；不要让旧主库重新可写 |
| 写并发度为 1 | 写事务串行；读不受影响 | 需要更高写并发要接行级锁（见 `architecture.md` §2.5） |
| 提升会丢掉主库未发送的尾段 | 未同步复制的写入可能丢失 | 开 `sync_replication`，或提升前确认 `lag_lsn == 0` |
| 租约用墙钟 | 时钟漂移缩小安全窗口 | 强制 NTP，偏移 < `ttl/3` |
| 旧 WAL 记录没有 CRC | 升级前写入的历史记录仍可能把介质位翻转当成合法记录 | 新写入记录自带 CRC32；完整记录校验失败会拒绝恢复而不是静默截尾 |
| 基准备份是全量拷贝 | 大库首次同步慢 | 页级增量备份（`rebase_from_server`） |
| witness 节点没有数据水位 | 只投票不带数据的 witness 没听过 leader 心跳时，`last_lsn=0`，会把票投给第一个候选——如果那是落后候选，它会带着旧数据当选；witness 的 `match_lsn` 恒为 0，**不计入**"多数派真正持有"的提交水位（`verified_commit_lsn` 只用 `match_lsn` 算，心跳与投票都如此） | witness 加入前必须让 leader 心跳先广播一轮水位；候选提升闸门 `candidate_lsn >= quorum_commit_lsn` 依赖心跳推进过的水位，水位为 0 的全新集群不受此限制 |
| 旧主库重启后双写 | 旧主库进程重启、裸 `Database(path)` 打开时不知道 fence/租约 marker 的存在，恢复写入即成双主 | 重启时必须带 `fence_path`/`lease_path`（打开即检；租约场景旧主库还要重新 `acquire` 才能恢复写） |
