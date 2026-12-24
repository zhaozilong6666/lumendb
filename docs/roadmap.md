# LumenDB 路线图

LumenDB 是一个长期项目。路线图按“基础设施 → 优化器 → 存储/复制”分层，
每一层都必须先具备可验证的输入、明确的完成标准和回退路径，避免出现功能
已经宣布完成、但下游依赖仍然悬空的情况。

## 当前基线

- 全量测试：4133 passed（并行 8 进程，本机约 121s；串行模式用例数相同）；
  `LUMEN_CONCURRENT_DML=1` 为 4128 passed + 5 skipped（并发写模式的显式事务
  VACUUM 回滚被明确拒绝、loser DML 走逻辑撤销没有物理 undo 段，对应用例按模式跳过）。故障注入覆盖
  fsync/WAL 追加/页写/torn/ENOSPC，见
  [`docs/faults.md`](faults.md)。确定性重放（200 seeds × 5 场景）已进 CI。
- DML 单列等值条件已索引下推：8 线程 ×1000 行 + 800 次热点自增，默认热点
  34.40s → 0.81s（23.3 → 987.8 ops/s），并发 49.97s → 0.82s（16.0 → 976.1
  ops/s），最终 `final_rows=8001`、`hot_value=800`。
- 质量门禁：`python scripts/gates.py` 跑全量测试、变异清单有效性、账本 drift
  与账本证据校验。证据校验用只读的 `verify --check`：`failed` 才红；
  `unchecked/manual/external` 记为 partial，CI 页面 URL 不会因为“这台机器
  读不到 GitHub”被误判成假事实。
- 并发 DML 实验模式已落地（`Database(concurrent_dml=True)`，默认关闭）：
  DML 走 `read_guard` + 行/键锁 + 页 latch，目录保存短锁，索引根页跨语句
  共享（`root_cell` + `Catalog.index_root_lock`），回滚走逻辑路径（WAL
  `no_undo` 哨兵 + VACUUM 回收），DDL 仍物理可回滚；保存点事务在并发模式下
  默认走行级逻辑 undo，堆 INSERT/UPDATE/DELETE 改记逆操作闭包，保存点存续期间
  其它写者可提交；`--physical-savepoints` 退回排空在途语句后独占写者锁。
  跨会话 DDL 会先拒绝仍有行 undo、未提交写入或旧快照的事务；逻辑保存点的
  晚升级路径也走同一套检查，避免绕过 DDL 门。
  详见 `docs/concurrency.md`。
- 代价模型基础设施：`plan/cost.py` 已提供扫描/过滤/连接/投影/聚合/排序/
  集合/`LIMIT` 的基数与 CPU 估算，并已接入 `EXPLAIN` 的 `rows≈/cpu≈`
  标注；已接入 3–8 个逗号连接源的左深动态规划。索引访问也有代价估算
  （B+ 树树高 + 按表规模缩放的回堆成本），命中后与顺序扫描 + 过滤比
  `rows + cpu`，代价更高就把候选让位给顺序扫描并把依据写进 `reason=`。
  等值侧支持纯 AND 链覆盖复合索引全部列的多列查找，取列数最多的索引；
  未覆盖的谓词一律退回全表扫描。
  范围侧支持 `a = 1 AND b > 2` 的复合前缀范围：等值列按索引列顺序拼前缀，
  执行时用 `prefix_equal` 复核，防止 tuple 下界放过别的前缀行。
- 组提交已落地：WAL 追加/刷盘线程安全，提交 leader 合并刷盘，单提交语义
  不变。
- 自动 checkpoint 已落地：WAL 增长超过 `checkpoint_wal_bytes` 或累计提交数
  达到 `checkpoint_every_commits` 时刷脏页、写 CHECKPOINT 并前移
  `checkpoint_lsn`；手动 `CHECKPOINT` 保留。
- WAL 分段回收已落地：新库使用分段 WAL，checkpoint 后按安全 LSN 删除旧段，
  活跃事务的 BEGIN 之前的历史不会被回收。
- 物理复制垂直切片已落地：新页首次修改时写 `PAGE_IMAGE`，主库通过 TCP
  `WALServer` 提供基准备份和物理 WAL 流，`Replica` 按 LSN 重放页更新与事务
  状态，拒绝写入，并支持手动提升。
- 外键主线已闭环：引用完整性、级联动作、DDL、延迟约束、`NOT VALID` /
  `VALIDATE`、`TRUNCATE` 依赖、依赖删除 `CASCADE`。
- SQL 查询：相关子查询（单层/多层）、FROM 派生表、列别名列表、派生表内部
  `WITH ... SELECT`。
- 优化器已做基于代价的连接顺序枚举：3–8 个逗号连接 / 纯 INNER 显式链用左深
  动态规划挑 `rows + cpu` 最小的顺序，单源谓词下推，残余谓词仍保留兜底
  `Filter`；外连接与混合 `JOIN` 保持书写顺序、不下推。
 - 论文驱动的测试与优化坐标见 [`docs/literature.md`](literature.md)：条件感知数值
   oracle、计划差分 oracle、SQL 规范参照模型、有界崩溃点与复制历史检查。

## 分层路线

### 第 1 层：优化器基础设施（完成）

目标：在不改变结果语义和输出顺序的前提下，先建立统计与代价模型。

1. **基数估算**
   - 基表：使用 `TableDef.row_count_hint`；空表或统计缺失时回退到默认值。
   - 过滤：等值、范围、其他谓词分别使用可配置选择率。
   - 连接：按等值键数量计算选择率，结果下限为 1 行。
   - 派生表/CTE：暂时使用默认基数，后续可接入 `ANALYZE` 统计。
2. **代价模型**
   - 嵌套循环：`left_rows * right_rows`。
   - 哈希连接：`left_rows + right_rows`，并区分 build side。
   - 输出 `rows / cpu / total` 三个量，供 EXPLAIN 和后续枚举使用。
3. **回归护栏**
   - 代价模型独立单元测试，不依赖执行器。
   - 任何改变连接顺序的提交必须同时验证：结果集（含重复行）、`ORDER BY`
     稳定性、`NULL` 语义、外连接语义。
   - 暂不改变现有执行顺序，避免在缺少护栏时引入结果顺序回归。

完成标准：`plan/cost.py` 有稳定 API 和测试；EXPLAIN 已输出估算行数、CPU
与置信度（本次完成）。

### 第 2 层：连接顺序与谓词下推（MVP 已完成）

前置条件：第 1 层完成，且存在结果顺序回归测试。

1. 只对纯 `INNER JOIN` / 逗号连接枚举顺序；`LEFT` / `RIGHT` / `FULL` 保持
   原顺序。
   - **已完成（逗号连接 + 纯 INNER 显式链）**：3–8 个源用左深动态规划
     选择顺序；纯 `INNER` 的显式 `JOIN` 链会先展开为源集合再枚举，外连接/
     混合 `JOIN` 仍保持原序。
2. 从 `WHERE` 中提取跨数据源的等值谓词，转成连接键；其余谓词下推或保留在
   `Filter`。
   - **已完成（等值键 + 单源下推）**：跨源 `列 = 列` 附加到 `Join` 的哈希键；
     只引用一个数据源的合取项会下推到该扫描之上（`Filter`），完整 `WHERE`
     仍保留为最终兜底 `Filter`，残余谓词不会漏判。显式外连接/混合 JOIN 不做
     下推。
3. 用动态规划枚举左深连接树，代价取 `rows + cpu` 加权和；源数量超过阈值
   （例如 8）时回退原序，避免指数爆炸。
   - **已完成（DP 版）**：在 3–8 个源内对“已选源集合”做左深动态规划，
     代价取 `rows + cpu`；每一步优先选择有连接键的源。INNER 哈希连接会按
     估算选择较小的 build side；显式 `JOIN`、外连接和超过 8 源回退原序。
4. 输出顺序变化必须由测试显式接受；需要稳定顺序时由 `ORDER BY` 保证。
   - **已完成**：重排后用顶层 `Project` 还原 SQL 书写顺序的输出列；无
     `ORDER BY` 时行顺序仍不承诺稳定。

完成标准：TPC-H 风格的小型固定数据集上，连接顺序与代价符合预期；全量测试
通过；EXPLAIN 能显示估算行数与选择理由。

**验收补充**：`tests/unit/test_optimizer_acceptance.py` 用三表固定数据集锁定
“SQL 书写顺序不是最优时重排、输出列还原、`NULL` 行保留”；EXPLAIN 现在同时
输出 DP 搜索过的状态数 `[candidates=N]`，并在最外层连接下逐条展开候选顺序的
代价（`candidate 1/N* ...: rows≈ cpu≈ total≈`）。逗号连接与纯 INNER 显式链均覆盖，
单源谓词下推已实现；外连接仍不下推。

### 第 3 层：存储耐久性

1. **组提交**：把同一刷盘窗口内的多个提交合并为一次 `fsync`；单提交语义
   不变，崩溃后仍只能看到完整提交。
   - **已完成**：`WAL` 追加/刷盘加锁；`TransactionManager` 用提交队列和
     单 leader，leader 一次刷盘覆盖多个目标 LSN，其余提交等到自己的
     COMMIT 记录持久化后才变为 `COMMITTED`。并发提交测试断言刷盘次数少于
     提交数，崩溃恢复测试仍通过。
2. **WAL 分段回收**：checkpoint 之后轮转 WAL，保留基础 LSN，恢复从
   `checkpoint_lsn` 之后开始；旧段在确认无引用后删除。
   - **已完成**：新库默认使用 `wal-<first_lsn>.log` 分段 WAL；checkpoint 后
     只删除“最后一条记录 LSN 小于安全 LSN”的整段。安全 LSN 取活跃事务的
     最老 BEGIN LSN；没有活跃事务时取 `checkpoint_lsn`。旧单文件库继续走
     兼容路径。
3. **CHECKPOINT 策略**：按 WAL 大小或提交数触发，保留手动 `CHECKPOINT`。
   - **已完成**：`Database(checkpoint_wal_bytes=...)` 在每次提交后检查 WAL
     增长，超过阈值自动调用 `RecoveryManager.checkpoint`；
     `Database(checkpoint_every_commits=...)` 按累计提交数触发，二者可单独
     或同时启用，0 表示关闭，手动 `CHECKPOINT` 保留。
4. **autovacuum 触发层**：死行攒够就不再等人手工跑 `VACUUM`。
   - **已完成**：`TableDef.rows_deleted_since_vacuum` 是内存脏账（不落盘、
     不进目录版本），`DELETE` 记 affected、`UPDATE`/`UPSERT` 每条改写记 1、
     `TRUNCATE` 与 `VACUUM` 清零；提交路径收尾时，若 `max(autovacuum_threshold,
     autovacuum_scale_percent% × 行数)`（默认 50 / 10%）被跨过，且库里没有
     别的活跃事务，就新开事务跑一次整表 `VACUUM`。只在自动提交路径触发
     （显式事务里 RID 重排会串改未提交视图），并发写模式下 DML 走
     `read_guard`、提交点上读者名额未退，这类形状一律记欠账
     `_autovacuum_pending`，由 `run_pending_autovacuum()` 在语句退出所有门
     之后补收；维护失败只吞
     `StorageError`/`OSError`。`__init__` 的 `autovacuum*` 参数 + CLI 的
     `--no-autovacuum` / `--autovacuum-threshold` / `--autovacuum-scale-percent`
     一起暴露。`SHOW STORAGE FROM t` 增加 `dead_rows_since_vacuum` 便于运维。
     `tests/unit/test_autovacuum.py` 锁定阈值形状、关闭开关、显式事务推迟到
     COMMIT 出口补收、纯读提交不自锁。
5. **oldest-xmin 水位 + 按页增量回收**：不再整表重排才能收死行。
   - **已完成**：`TransactionManager.oldest_active_xid` 给出水位——`xid < 水位`
     的事务结局已经完全确定，它改写的版本不会再被任何活跃快照看到。
     `HeapFile.vacuum_pages(txn, active_txns, max_pages=64, start_page=...)`
     按窗收版本：判据是"对所有活跃事务都不可见"（`dead_for_all`），只做
     tombstone + `compact`，**不**复位页、**不**重建索引、不改 RID。
     根记录只在整行都不可见时才删（`_row_has_visible_version` 沿 `newest`
     回溯），aborted 版本一律保留（它可能是"新版本回滚、旧版本重新可见"
     那段链上的桥）。游标 `TableDef.vacuum_cursor_page`（内存账，不落盘）
     记住下一窗起点，走到链尾复位成 `INVALID_PAGE_ID`，下次从根页重扫。
     SQL 面：`VACUUM <表> PAGES n`（必须指定表名，与
     `FULL`/`SHRINK`/`RETAIN` 互斥）；自动回收用
     `Database(autovacuum_pages=n)` / CLI `--autovacuum-pages n` 切到这条
     路径。切换后**不必**等别的活跃事务退出、也不必拿 `exclusive_guard`
     ——这是自动回收第一次能和并发快照共存。增量路径按实际收掉的版本数
     扣减脏账（整表路径清零），否则尾部那批死行再也等不到下一轮。
     `SHOW STORAGE FROM t` 增加 `vacuum_cursor_page`。
     `tests/unit/test_autovacuum.py` 覆盖：一窗只收一间页、扫到链尾复位、
     别的快照看得见时一条不删、与 FULL/SHRINK/RETAIN 互斥、
     `autovacuum_pages` 下并发事务不挡触发。
   - **已完成**：增量路径也回收"整行已死"的根记录——先按 `(key, RID)` 点名
     摘掉指向死根的索引项，再让后续 INSERT 复用 tombstone 槽位；活行 RID
     不变，索引不重建。整页复位与页链摘除仍属整表重排路径。

6. **autovacuum 后台 worker**：不再只在提交路径上顺手收。
   - **已完成**：`Database(autovacuum_interval_ms=n)`（CLI
     `--autovacuum-interval-ms n`，默认 0 = 不起线程，行为与上一版一致）
     非零时起一个 daemon 线程 `lumendb-autovacuum`，`Condition.wait(naptime)`
     睡够或被叫醒就扫一遍目录，把死行跨过阈值的表收掉。提交点记下欠账
     （`_defer_autovacuum`）时顺手 `notify` 叫醒它，不必干等一个 naptime；
     起线程后提交点不再自己扫 `_autovacuum_backlog`（那是全表遍历，白扫）。
     提交点与后台线程之间用非阻塞的 `_autovacuum_gate` 互斥：两边同时判定
     "该收了"时只有一边真的跑，另一边直接返回。线程在 `close()` 里先于
     `stop_async_committer`/`flush_all`/关句柄停下（`stop_autovacuum_worker`
     join 10s），`_autovacuum_stop` 一旦置真不复位。只读副本与
     `--no-autovacuum` 都不起线程。`tests/unit/test_autovacuum.py` 覆盖：
     默认不起线程、没有新语句也能靠 worker 收干净、close 后线程退出、
     只读副本不起线程、负数 naptime 报 `ValueError`。

完成标准：崩溃注入测试覆盖“提交后、checkpoint 中、WAL 轮转后”三个时点；
恢复结果与未崩溃基线一致。

- **已完成**：崩溃测试覆盖已提交事务、checkpoint 刷脏页后崩溃、checkpoint
  元数据写入失败、活跃事务 checkpoint 后崩溃、WAL 轮转后崩溃；恢复结果与
  未崩溃基线一致。第 3 层可进入第 4 层。

### 第 4 层：复制与只读副本（核心已完成，外围仍是 MVP 级）

前置条件：第 3 层完成，WAL 具备稳定的段边界与基础 LSN。

1. 物理日志流：主库发送 WAL 记录，副本按 LSN 重放。
   - **已完成（垂直切片）**：`PAGE_IMAGE` 记录在新页第一次修改时携带完整
     页镜像，解决“页分配/初始化不单独写 WAL”导致的副本缺页；`WALServer`
     用换行 JSON（二进制 base64）提供 `backup` 与 `replicate` 请求，`Replica`
     按 LSN 递增重放 `PAGE_IMAGE` / `UPDATE` / `CLR` / `BEGIN` / `COMMIT` /
     `ABORT`。主库 WAL 的 `retain_lsn` 会按副本请求起点保留记录；`WALServer`
     可配置 `slot_path`，把副本 ack 的 `confirmed_lsn` 原子持久化，并在服务
     重启时恢复保留点。若副本落后于已回收段，明确报错要求重新基准备份。
     `status` 请求返回主库 `last_lsn`、WAL `base_lsn` 和槽位 `confirmed_lsn`，
     `Replica.lag_from_server` 用它计算网络延迟。
2. 只读副本：副本拒绝写入，提供快照读；延迟以 LSN 衡量。
   - **已完成（垂直切片）**：`Database(read_only=True)` 在 `_run` 入口拒绝
     非白名单语句；`Replica.lag_lsn` 返回待应用字节数；副本 LSN 以
     `replica.lsn` sidecar 原子落盘，重启从 marker 继续。
3. 故障切换：至少支持手动提升，明确数据丢失窗口。
   - **已完成（手动提升）**：`Replica.promote()` 关闭只读句柄并以读写模式
     重开；测试覆盖“主库关闭后副本提升并继续写入”。未复制的主库尾段会
     丢失，`test_promote_keeps_only_replicated_prefix` 明确了这一前缀语义。

**基准备份写冻结**：`Database.snapshot()` 持有写路径的 `RLock`，要求无活跃
事务，先 checkpoint 再读数据文件；新写语句被挡在锁外，读查询仍可继续。
`WALServer.backup` 和 `Replica.bootstrap` 都走这条路径。

**手动提升 fencing**：`Replica.promote(fence_path=..., node_id="replica")`
先原子写提升 marker；旧主库用 `Database(write_fence=PromotionFence(...).assert_writable)`
配置写回调，在 marker 指向别的节点时拒绝写语句。它依赖共享文件，不是自动
选举或网络租约。

**自动提升 MVP**：`ReplicationMonitor` 每轮先检查 `status` 再拉一批 WAL；
连续网络失败达到 `max_failures` 后调用同一个 `promote(fence_path=...)`。
逻辑错误（槽位已回收）先尝试 `rebase_from_server` 页级增量重建，成功
返回 `rebuilt`，失败才返回 `needs_attention`，不会自动提升。
`ReplicationMonitor.start()` 可在后台线程按 `poll_interval` 周期跟随，
`stop()` 停止；`promoted` / `needs_attention` 会让后台循环退出。heartbeat RPC、
多数派续租和 `LeaseKeeper` 已做 MVP；客户端重定向已做 MVP
（`WALServer(redirect_to=...)` / `WALClient(follow_redirects=True)`），
网络分区下仍要求共享 fence。

**心跳超时驱动选举**：`ReplicationMonitor(election_timeout=...)` 在副本挂
quorum 时启动 `QuorumNode` 选举看门狗——超过 `election_timeout` 收不到
leader 心跳（或从未收到）就自动 campaign，覆盖"复制流连接半开挂住、
status 不失败但 leader 已死"的场景。看门狗每轮等待带 ±35% 抖动，
多个 follower 不会永远同票瓜分；提升成功后立刻停看门狗（leader 收不到
别人的心跳，不能自我逼停）；未显式配置 `heartbeat_interval` 时用选举
超时的一半自动维持心跳。竞选失败分两类：票不够 / fence 已有更高提升
LSN 回 FOLLOWING、下个超时重试（输家被赢家心跳喂住自然退出）；持久化
/闸门类失败才 NEEDS_ATTENTION。

**多数派投票 MVP**：`QuorumNode.campaign()` 递增任期，向 `peers` 发送
`vote_request`，只有拿到集群多数票才写提升 fence；投票节点持久化
`term/voted_for/last_lsn`，会拒绝落后于自己 LSN 的候选，也会拒绝旧任期。
`Replica.promote_with_quorum()` 把投票和切换读写串起来，投票失败时副本保持
只读。`ReplicationMonitor(quorum=...)` 的自动提升也走这条路径；没有多数票时
返回 `needs_attention`，不会退化成单机提升。传入 `lease_path` / `lease_ttl` /
`lease_keeper_interval` 时，监控器会把租约和写围栏一并带到自动提升后的主库，
避免“自动提升成功但新主库没有租约围栏”的接线缺口。这不是完整 Raft：已有
基础 heartbeat RPC、独立 `HeartbeatLoop` 与多数派续租，也有 prefix-checked
`append_entries` MVP；`promote_with_quorum` 的心跳循环每轮会通过
`push_entries_to_peers` 推一批记录（一轮最多 10 批加速追平）。逐条
per-entry term 已做：`VoteState.log_terms` 按 LSN 记录任期分段，
`append_entries(entry_terms=...)` 重放成功后逐条落段，拼接点
`(prev_lsn, prev_term)` 与本地任期不一致时拒绝并要求重建
（`rebuild_required`，原因记入 `Replica.last_push_rejections`），
基准备份流不带任期、follower 无任期知识时首次接触信任 leader。
自动重建闭环已做：leader 把 `rebuild_from` 基准备份端点随请求下发，
follower 分叉时经 `QuorumNode.rebuild_callback` 后台重新基准备份并
`reset_progress` 对齐 match/清空旧任期分段，重建后下一轮心跳自动
恢复推送；拒绝原因变化会记 warning，`ReplicationMonitor` 可读
`last_push_rejections` 快照。预投票不再检查 `voted_for`（那是当前任期的
真实投票，检查会让故障切换永远过不了预投票）；leader 心跳携带
`last_term`，基准备份接入的 follower 靠它补任期知识，否则竞选时
`last_term=0` 会被有任期历史的节点拒绝、永远选不上。双候选同窗竞选
已收敛：心跳轮检测到本节点的仲裁节点改投别人（`voted_for != 自己`）
时旧主库立即降级，不留双主窗口；`fence_path` 在无租约时也默认把
`assert_writable` 接进写路径，新主库提升后旧主库下一笔写即被拒。
分歧尾巴截断已实现（`Replica._truncate_divergent_tail`）：leader 把任期
分段随 `append_entries` 下发，follower 用 `VoteState.common_ancestor` 算出
最后一个共同历史点，只把"祖先之后写过"的本地页点名要回（`snapshot_pages`
的并集语义：变化页 ∪ 点名页）、按 leader 的总页数截短文件、进度回退到新
基线重放重叠段；拿不到祖先（旧服务端 / 无共同知识）时仍退回整库重建，
全量重建仍是最后兜底。commit index 由 leader 按多数派 `match_lsn` 算出
`verified_commit_lsn` 自证，同步屏障/提升闸门只信它；follower 侧抄 leader
口头值的做法保留（标准 Raft 行为，不做 match 表广播），理由见
[`docs/replication-commit-index.md`](replication-commit-index.md)。
重建路径已是**增量优先 + 全量回退**：`rebase_from_server` 页级增量失败
（本地页损坏 / 主库已回收旧页）时自动 `rebuild_from_scratch` 全量重拉，
旧数据文件改名到 `broken-<时间戳>/` 保留取证、不删除，重建后仍是只读副本。
网络分区时多数派不可达会明确失败，双写防护靠共享 fence + TTL 租约
两层兜底；**多数派写确认**（`require_majority=True`）为每笔写加了事前闸门：
最近一轮心跳应答不足半数就抛 `QuorumUnavailableError`（SQLSTATE `57P03`，
重试策略 `retry_statement`——这笔一个字节都没写，分区恢复后重试同一事务
即可），从根上堵住"两侧分区各自提交"的窗口。细节见下面第 4 层。

**重启双写防护（fence/lease 打开即检）**：fence 与租约此前只接在运行中
的写路径上，旧主库被 fence 后若进程崩溃重启，重开的裸 `Database` 不知道
marker 的存在，恢复写入即成双主。现在 `Database(fence_path=..., node_id=...)`
/ `Database(lease_path=...)` 在非只读打开时立即校验共享 marker（fence 指向
别的节点拒绝打开；租约无主/他人持有/已过期一律拒绝，旧主库必须重新
`acquire` 才能恢复写），并在调用方未提供更强围栏时把检查持续接进写路径
（打开后别人才提升的场景在下一笔写上被拦）。只读打开放行——被废黜的旧
主库仍可当只读观察者。`Replica.promote` 重开可写库时透传两个路径，
提升后的新主库重启同样受自己写的 marker 保护。follower 落后到 leader
WAL 起点之前时，leader 的 `push_entries_to_peers` 会主动下发
`rebuild_hint`（提升后新 WAL 从 applied 边界开始，`base_lsn` 不可用，
用 leader 的 applied 位置判断缺口），follower 收到后跳过 prefix 校验
直接走基准备份自愈，落后副本不再停在原地干等（端到端验收
`test_lagging_follower_gap_triggers_auto_rebuild`）。

**写租约 MVP**：`Lease(path, node_id, ttl=...)` 把持有者、任期和到期时间
原子写入共享文件。主库每笔写语句前通过 `Database(write_fence=lease.assert_writable)`
检查租约，超过 TTL 没有 `renew` 就自行停写；候选节点必须等旧租约过期才能
`acquire`。`QuorumNode.campaign(lease_path=...)` 在多数票之后获取租约，
`Replica.promote_with_quorum(lease_path=...)` 把租约接到提升路径。它依赖
共享文件和大致同步的墙钟，不是完整的 quorum heartbeat lease；时钟漂移会
改变安全窗口。`QuorumNode.heartbeat_round()` 向 peers 发送 `heartbeat`
RPC，`renew_lease()` 只有拿到多数派确认才续租；`LeaseKeeper(renew=...)`
可把续租切换到 quorum 路径。`Lease` 用 `<lease>.lock` 串行化 acquire/renew/release，
`LeaseKeeper` 在后台按 TTL 比例续租；进程崩溃留下的锁文件按失败关闭处理。
`Replica.promote_with_quorum(..., lease_keeper_interval=...)` 可在提升后
自动启动 keeper，`Replica.close()` 会先停止续租再关闭数据库句柄。
提升时还会把 `LeaseFence` 装到新主库的 `write_fence`，租约被释放、过期，
或本节点观察到更高任期后写语句立即失败；`lease_loss_callback` 可接收
keeper 续租失败通知；`lease_loss_stepdown=True` 时 keeper 失败会直接
`step_down()` 切回只读；keeper 的本地续租也把当前任期传给 `Lease.renew()`，
任期落后时续租失败，不会继续持有旧任期租约。`heartbeat_round()` 收到更高任期响应会推进本地
任期并清空投票，为旧主库自动停写提供任期依据；独立 `HeartbeatLoop` 可在后台
周期发送心跳并在观察到更高任期时回调上层停写；回调异常只记录到 `last_callback_error`，不会终止心跳线程。

**第 4 层的核心能力已经清空，但外围几项还停在 MVP 级，所以不宣布"整体完成"**：

- 自动故障切换的 **MVP 已做**（`ReplicationMonitor` 连续网络失败后自动
  `promote` + 共享 fence），客户端重定向 MVP 已做（`WALServer(redirect_to=...)` + `RedirectError`，
  `ReplicationMonitor` 会跟随最多 3 次），多数派投票和 TTL 写租约 MVP 已做
  （`QuorumNode.campaign()` / `Replica.promote_with_quorum()` / `Lease`）。
  leader 选举已有预投票、任期推进、心跳看门狗与双候选收敛；日志复制协商已有
  逐条任期 + 拼接点校验 + 共同祖先截断 + `verified_commit_lsn` 自证；**多数派
  写确认已做**（见下）。这条清单已经清空。
- **多数派写确认已做**：`Replica.promote_with_quorum(require_majority=True)`
  把 `MajorityWriteGuard` 装在写围栏链最外层（先租约、再多数派），每笔写前
  检查"最近一轮心跳应答数是否仍过半"，不足即抛 `QuorumUnavailableError`
  （SQLSTATE `57P03` / `retry_statement`：这笔没写，分区恢复后重试安全）。
  三个刻意的设计选择：
  - **事前而不是事后**：`QuorumCommitBarrier` 管"多数派持有这次提交没有"
    （超时抛 `40003`，结果未知）；闸门管"我还该不该写"（抛 `57P03`，确定
    没写）。分区两侧各自本地成功才会产生冲突，所以只有写前拒绝能消掉窗口。
  - **默认失败开放、可切失败关闭**：`last_acks < 0`（一轮都没跑过）时放行，
    否则单机部署和刚提升的主库会在第一笔写上被误杀；`majority_strict=True`
    把未知态也当失败，适合宁可停写不能分裂的场景。
  - **测量过期即作废**：`last_acks` 记的是**实际发生过的**握手结果，连同
    当时的集群规模一起存；扩容/缩容后规模对不上就退回未知态重新测，绝不
    拿旧的应答数当证据。没有心跳循环时 `require_majority=True` 直接拒绝
    提升——闸门的数据源就是心跳，装了也永远停在未知。
  测试：`tests/unit/test_majority_write.py`（12 例，含"3 节点丢 1 个仍可写"
  与"分区后写被拒且行数不变"）。
- 复制流认证/TLS、压缩、二进制帧、长连接、断点续传与真实网络故障注入：
  **六项 MVP 都已做**，但都停在"能跑通、有测试钉住"这一级，离可运维还有距离
  （证书轮换要靠部署层；故障注入只覆盖本进程 socket 调用；续传在服务端重启后
  会退化成整份重传，这条有测试，但"跨重启保留快照"没做也不打算做）。
  - **长连接复用已做**：`WALClient(keepalive=True)` /
    `Replica.replicate_from_server(keepalive=True)`；服务端 `_handle` 按请求
    循环，同一连接可混用压缩与二进制帧，空闲超时回收，断连由客户端丢弃重连。
    本机回环收益可忽略，跨网络追平时省掉每批一个 RTT。**应用层心跳已做**：
    `WALClient.ping()` 发一条真实往返（`ping`/`pong`，pong 带当前 LSN），
    对端没响应抛 `StorageError` 而不是像 `status()` 那样返回全 0。写这条测试
    时撞出并修掉一个真实缺口：`WALServer.stop()` 此前只关 listen socket 和
    join 处理线程，**已建立的长连接仍在应答**——"服务停了但还能连上"，探活
    会被骗；现在服务端记录活跃连接并在 `stop()` 里逐个 shutdown+close。
  - **二进制记录帧已做**（`binary_records=True`）：WAL 记录走 `B` + 定长头 +
    原始 payload，8,124 条记录的流体积 1,634,288 B → 863,144 B（1.89x，省
    47.2%）；非记录消息仍是 JSON 行，按首字节分派，老客户端不受影响。
    端到端 apply 时间在本机差异落在噪声内（apply 由页操作主导），收益体现在
    流字节与省掉的 base64 解码。
  - **认证/压缩/TLS 已做 MVP**：`WALServer(token=...)` / `WALClient(token=...)`
    在每条请求上校验共享 token；`WALClient(compress=True)` 让响应行使用
    zlib 压缩；`WALServer(ssl_context=...)` / `WALClient(ssl_context=...)`
    可以走标准库 TLS；服务端 `SSLContext.verify_mode = CERT_REQUIRED` + 客户端
    证书即双向认证，已有测试覆盖。证书分发和轮换仍需部署层补齐；主机名校验由客户端 `server_hostname`
  控制，已有“错误主机名必须握手失败”的测试。
  - **基准备份断点续传已做**：`WALClient.backup_to(target, resume=True)` 会读
    目标旁边的 `<name>.part.progress`，把上次拿到的**快照 token** 带回给主库；
    主库认这个 token 就只补剩余字节（`backup_begin` 回 `resume_ok=true` +
    `offset`），不认就整份重传。token 由 `WALServer` 在拷完快照后生成并缓存，
    缓存只留一份（新快照顶掉旧的并删旧临时文件），`stop()` 时收走。
    `Replica.rejoin_from_server(..., resume=True)` / `lumendb rejoin --resume`
    在"目录里只有半份下载"时接着收，不归档。
    **为什么不是按 `checkpoint_lsn` 判断**：`snapshot_file` 每次调用都会先跑
    一次 checkpoint，`checkpoint_lsn` 因此每次都会前进（库完全没变也一样），
    拿它当"是不是同一份快照"的判据永远为 false。实测两次独立快照在偏移 40
    处不同（就是 checkpoint_lsn 字段），所以逐字节相等只可能来自"复用同一份
    缓存"。
    **代价与边界**：续传省的是重传字节，不省主库那次 checkpoint 与拷贝；
    主库换了快照（哪怕只多一条提交）就必须整份重传——宁可多传，不能拼。
  - **网络故障注入已做 MVP**：`faults` 新增 `replication.connect` / `replication.send` /
    `replication.recv` 三个传输动作粒度的注入点，错误种类加了 `reset`
    （`ConnectionResetError`）与 `timeout`（`TimeoutError`）。`WALClient._connect`
    在建连前、`_exchange` 在发送与读取前，`QuorumClient` 的四个 RPC 在同样的三处
    各插一次。已钉住的不变量：链路故障走 `OSError` 分支计入
    `ReplicationMonitor.failures` 并能在达阈值后自动提升（旧主库随即
    `NotSupportedError`）、链路恢复后 `failures` 归零、keepalive 客户端在发送失败
    后丢弃坏连接且下一次请求能重连。**覆盖面**：只模拟本进程 socket 调用的失败，
    不模拟真实链路丢包/重传/乱序，也没有跨进程时钟注入。
- 副本查询与 apply 的并发调度**已做，原子单元是事务**：`Replica.apply`
  仍按 `_apply_chunk_size`（默认 512）分组、组间释放数据锁，但**切点只落在
  COMMIT/ABORT 之后**，服务端 `fetch` 也回退到批内最后一个事务边界——读者在
  任何组边界看到的都是"完整事务前缀"，顺序扫描与索引扫描不会再对不上
  （按记录数硬切时能看到"表页已应用、索引页未应用"：400 行 + 二级索引 +
  `_apply_chunk_size=1` 的对照实验从 7 次错位降到 0，且修复前伴随
  `BTreeInvariantError`）。`_pending_reads` 启发式只决定"要不要让出"，不承担
  正确性；拉取循环的串行化拆到 `_fetch_lock` 上。跨语句一致视图用
  `Replica.snapshot_read()`（上下文期间 apply 停摆，只用于短读）。单事务记录
  数超过 `max_records` 时无法对齐，窗口仍在（降级路径，见
  `docs/replication-correctness.md`）。
- 多副本槽位已做 MVP：`WALServer(slot_dir=...)` 每个 `replica_id` 一个
  `<id>.confirmed`，主库保留点取所有槽位的最小确认 LSN；`Replica` 在
  bootstrap 后先 ack 基准备份 LSN，避免新副本把保留点钉在 0。槽位仍保存在
  单个主库数据目录里，没有跨节点槽位目录或槽位复制；`WALServer.list_slots()`
  和 `drop_slot(replica_id)` 支持副本退役后回收保留点。
- `Database(wal_retain_lsn=read_slot(...))` 覆盖启动顺序：在恢复和自动
  checkpoint 之前恢复保留点；多副本场景需要把最小确认 LSN 传给这个参数。
- 基准备份已改为 `snapshot_file` + `backup_stream` 分块传输，不再把整个
  数据文件读成 bytes；页级增量基准备份已做：`snapshot_pages(base_lsn)`
  只导出 pageLSN 大于基础 LSN 的页，副本可在 WAL 已回收时重建文件。
  基准备份的压缩已做：`WALClient(compress=True)` 会让 backup_stream /
  incremental 的分块响应行同样走 zlib（压缩 roundtrip 有测试覆盖）。
  断点续传已做：`backup_to(target, resume=True)` 按服务端快照 token 续传，
  换快照/重启即整份重传，见 [`docs/replication-resume.md`](replication-resume.md)。
- 基准备份的写冻结依赖 `Database._write_lock`；它把主库写语句串行化，
  读查询仍可并发。跨进程/绕过 Database 的直接磁盘写不受保护。

**旧主库重新加入**：`Replica.step_down()` 只把自己切回只读，并不等于"能安全
加入新集群"——旧主库可能留下**分叉尾巴**（崩溃前已提交、但从未复制出去的
事务），而页级增量重建（`rebase_from_server`）只覆盖"新主库 pageLSN 更新过的
页"，分叉页不会被覆盖，副本会带着新主库不认的行继续服务。因此新增
`Replica.rejoin_from_server(host, port, path)`：把旧目录整体归档为
`<name>.stale-<YYYYMMDD-HHMMSS>`（可指定 `archive_dir`，**归档不删除**，
保留现场供审计），再走全量基准备份；返回值带归档路径。
`tests/unit/test_rejoin_as_replica.py` 用"旧主库多提交 5 行、副本提升为新主库"的
场景验证：重新加入后只看到集群真实前缀的 10 行（分叉 5 行按预期丢弃），
节点只读、且能追平提升后的新写入。命令行同样可达：
`lumendb rejoin --path <旧目录> --host <新主库> --port <复制端口>`（可选
`--archive-dir` / `--token` / `--replica-id` / `--compress` / `--binary`），
打印归档位置与重建后的 `applied_lsn`。
完成标准（整体第 4 层）：主库写入、副本追平、主库崩溃后副本可提升；有延迟
与丢失窗口的量化报告；上述未完成项至少补齐复制槽、写冻结基准备份和提升
fencing。

**当前状态**：上述三条已补齐；延迟/吞吐与丢失窗口的实测见
[`docs/replication-bench.md`](replication-bench.md)，多区间页 diff 已把同一
场景的副本延迟从 13.9 MB 降到 1.1 MB，响应行压缩和标准库 TLS 已作为可选
传输层落地。多数派投票、客户端重定向、增量基准备份、TTL 写租约和
heartbeat RPC / quorum 续租已做 MVP；投票比较已升级为
`(last_term,last_lsn)` 字典序，心跳会把多数派提交水位带给 follower，
更高任期会让候选放弃本轮提升；关闭/降级与在途 SQL 的竞争也已收口
（close 等待只读语句、回滚线上事务）。日志协商已到 prefix-checked
`append_entries` + 逐条任期 + 分叉/缺口自动重建（重建替代尾巴截断）；
心跳超时自动竞选与双候选收敛已做；双写防护为共享 fence + TTL 租约 +
重启打开即检（`fence_path`/`lease_path`）三层兜底，不是完整的多数派写
确认。副本查询与 apply 的并发调度已做 MVP（批内分组让出）；提交水位
已拆成"leader 口头告知"与"多数派自证"（`verified_commit_lsn`，同步复制
屏障只信后者），且**当选即算**（campaign 用本轮赞成票的真实进度立刻推进
自证水位，第一笔写不必等心跳）。

写/读路径在 2026-11-17 拿到三个可量化收益（见 `docs/concurrency.md`
第 1.5 / 1.7 / 1.8 步）：

- DML 只在**目录结构指纹变化**时持久化目录，逐行 INSERT 的 WAL
  13,006 B/行 → **794 B/行（1/16.4）**；
- 自动提交的只读语句不再写 BEGIN/COMMIT 记录（此前每条 SELECT 都要
  fsync），单次 `SELECT COUNT(*)` 1.45–1.52 ms → **0.18 ms（1/8.3）**；
- 服务端语句执行进线程池、只读语句走 `read_guard()`、目录访问加叶子
  RLock，两条连接的慢 SELECT 真正并行（写语句仍由 `_write_lock` 串行）；
- 结构性写（VACUUM / TRUNCATE / ALTER TYPE / DROP COLUMN）改走
  `exclusive_guard()`：读并发放开后，VACUUM 的"查 `active_xids` → 重排页"
  之间有 TOCTOU 窗口，现在等读者归零并挡住新读者再执行，顺带把 VACUUM
  从"遇并发读直接报错"变成"等读者退出（毫秒级）后独占执行"。

剩余差距：follower 的 commit_lsn 仍是 leader 口头告知（标准 Raft 行为，
见 `docs/replication-commit-index.md`，同步屏障/提升闸门已用
`verified_commit_lsn` 独立验证，不做 match 表广播）；单事务超过一个复制批
时 apply 的原子性（现为降级路径，彻底解决要索引项 MVCC）；写并发已降到
"行/键/DDL 三级锁"（`09376cb`），并新增 opt-in `concurrent_dml` 模式：DML
不再拿 `_write_lock`，B+ 树插入/删除均已 crabbing，索引根页跨语句共享，回滚
走逻辑路径（堆页/B+ 树页 `no_undo`，VACUUM 回收），并发模式保存点默认走
行级逻辑 undo，堆 DML 逐条记录逆操作，保存点存续期间其它写者可提交；
`--physical-savepoints` 退回独占写者锁。逻辑路径是 DML-only，保存点后一旦有行
undo，事务内 DDL/TRUNCATE/VACUUM 会被拒绝；尚无行 DML 时 DDL/TRUNCATE 先升级成
物理保存点。撤销的插入只标
`FLAG_ABORTED`。`concurrent_dml` 仍保持 opt-in：不是正确性没底，而是显式事务
仍是快照隔离（不是 PostgreSQL READ COMMITTED），静默切换会改变用户可见语义；
默认串行短事务吞吐也更好。文件级空间回收已补 MVP：离线 VACUUM 摘掉链尾
空页、REINDEX/VACUUM 旧索引页、普通 DML 的旧目录中间根页在提交后进入
元数据页空闲表（page 0 最多 1008 项），分配优先复用；数组满后溢出页挂进
FREE 页 next 链（page 0 只存链头），链随元数据持久化，重启后仍可复用并参与
关闭截尾；链损坏只泄漏空间、不会误用活页。关闭时先 checkpoint 再从文件尾
截掉连续空闲页。中间空页
仍只复用不搬移；在线 VACUUM 会把整页空链移到链尾后摘掉，交给空闲表。`VACUUM` 在线模式只保 RID、不重排
（有活跃事务时等 5s 后自动转在线，不再报错；版本索引只保留 38 字节记录头，
物理版本数默认上限 250,000，可由 Database/CLI 配置，超限失败关闭）。自动提交
UPDATE 的 READ COMMITTED 色彩与显式事务的快照隔离已写成契约并由测试钉住。
2026-11-26 D 连接淘汰原因可见：`EXPLAIN` 的连接行估算 `reason` 写明
“几个等值键、build 哪一侧”，无等值键时写明嵌套循环；DP 候选数继续由
`[candidates=N]` 暴露。候选逐项代价在 2026-12-12 起展开（见下）。

2026-11-26 D 统计目录视图：`SHOW STATISTICS [FROM table]` 只读输出
表/列/行数/n_distinct/null_frac/min/max/桶数/sample_rows，支持
`AT CATALOG VERSION n` / `AT TIME` 读取历史版本统计；ANALYZE 结果可直接核查。
`sample_rows=0` 表示全量，>0 表示抽样，解决“抽样后看不出是近似值”的问题。

2026-11-26 D ANALYZE 抽样：`ANALYZE [TABLE] t SAMPLE n` 用固定种子蓄水池抽样
只保留 n 行参与列统计，内存不再随全表 distinct 增长；行数仍精确计数，
`n_distinct`/直方图为近似值并在 notice 中注明。全量基线 1622。

2026-11-26 D 字符串范围统计：`ANALYZE` 为字符串列生成 16 桶等频直方图，
桶边界取排序后的实际值；范围谓词按整桶命中估算，边界按字典序比较而不是
数值转换。字符串范围从固定 0.33 变为统计驱动，`EXPLAIN` 可观测。

2026-11-26 A 仲裁节点生命周期收口：`QuorumNode` 的 serve 与 election-watchdog
改由内部 `ServiceRegistry` 管理，start 幂等、stop 反向、可重新 start；
`services_status()` 可观测。线程泄漏与多数派/租约/同步复制用例全绿。

2026-11-26 A 复制监控生命周期收口：`ReplicationMonitor` 的 poll 与
election-watchdog 改由内部 `ServiceRegistry` 管理，启动按注册顺序、停止反向，
`services_status()` 可观测；stop 后可重新 start。复制/故障切换/线程泄漏用例全绿。

2026-11-26 C 历史 schema 可查：`SHOW COLUMNS FROM table AT CATALOG VERSION n`
从目录历史根重建 `TableDef`，输出列名/类型/可空/主键/默认值；未知版本或表报
`42P01`。它只读目录，不读旧数据页，仍不是 `AS OF`。全量基线 1613。

2026-11-26 C 版本化 catalog 第一切片：目录 JSON 增加 `catalog_version` 与
`previous_root`，只有 schema 形状变化才递增；`Catalog.history()` /
`table_at()` 可回溯旧列，`SHOW CATALOG VERSIONS` 暴露版本链；回滚 DDL 恢复
版本号。普通 DML 的页根更新不再伪造新 schema 版本。
每个 schema 版本写入 UTC `created_at`，`Catalog.version_at_or_before(ts)` 可按
时间定位最近目录版本，`SHOW CATALOG VERSIONS` 增加第五列 `created_at`。
`SHOW COLUMNS FROM t AT TIME '…'` 把时间参数经 `version_at_or_before` 解析成
目录版本后再读历史列定义；`SHOW TABLES` / `SHOW VIEWS` 也接受版本号或时间，
从历史目录重建当时的表/视图清单。这只定位目录，不保证数据页可回到该时刻；
并发 DDL 仍是单写者，但历史链已经为 `AS OF SYSTEM TIME` 提供了索引骨架。
全量基线 1620。

2026-11-26 C 历史统计与样本可见性：`SHOW STATISTICS [FROM t]` 增加
`AT CATALOG VERSION n` / `AT TIME`，读取该目录版本的列集合与统计快照；
输出增加 `sample_rows`（0=全量，>0=抽样参与行数），抽样统计不再只能靠
notice 判断。全量基线 1622。

2026-11-26 ① AS OF SYSTEM TIME 只完成设计边界，见
[`docs/as-of-system-time.md`](as-of-system-time.md)：目录 `AT TIME` 不是数据
时间旅行；必须先有持久提交账本、历史可见性和 VACUUM 保留水位。
P0 第一切片已落地：`SHOW COMMIT LOG [LIMIT n]` 输出当前 WAL 窗口内
`xid / commit_lsn`，事务标记 COMMITTED 时才登记，重开从 WAL 重建；checkpoint
截断前的持久历史尚未保留。未实现 `AS OF` 前不宣称时间旅行。全量基线 1625。

2026-11-26 ① P1 第一切片：`HeapFile.scan_at(commit_lsns, target_lsn)` 按提交
LSN 截止点做历史顺序扫描，INSERT/UPDATE/DELETE 三个边界各有测试；未提交或
账本缺失的 xid 一律不可见。仍未接 SQL、索引、JOIN 与 VACUUM 保留水位，
所以它只是 AS OF 的存储层地基，不是用户可用的时间旅行。全量基线 1627。

2026-11-26 ① P3 SQL 表面：新增 `HistoryWindow`、`SHOW HISTORY WINDOW`、
`SELECT ... FROM t AS OF SYSTEM TIME LSN n` 与 `Scan.as_of_lsn`。窗口为
`[floor_lsn, latest_commit_lsn]`，floor 取最近 checkpoint / VACUUM 开始 /
DDL 开始的最大值；超出窗口报 `BinderError`。只允许基表顺序扫描，索引路径
禁用；同一查询里的 JOIN / 子查询 / CTE 必须共享同一 LSN；视图数据源、视图
定义内、显式事务内使用都拒绝。checkpoint 前的存量行按“水位前已提交”假设
保留，未知 `xmax` 严格报错。`tests/unit/test_as_of.py` 12 例（新增重开用例单文件 12 例通过）；全量基线 1638。
持久提交账本、VACUUM 保留水位、索引历史读仍未完成。

2026-11-26 并发 B+ 树删除路由修复：500 删 + 500 并发插时，叶分裂与父分隔键
更新之间有一个窗口，`delete` 会按旧路由落到左半、返回 `False` 并静默留下
`old0019` 这类残键（约 1/30）。`delete` 现在最多从当前根重试 8 次；隔离用例
连续 80 次 0 失败，默认/并发全量各 1638。

2026-11-27 ① P1 索引历史读：`IndexLookup` / `IndexRange` 带上目标 LSN；
索引项只作为候选根 RID，`HeapFile.get_at` 沿版本链解析目标点可见版本，再用
该版本的键复核谓词。索引里的旧键项不会把当前值冒充历史值；`CREATE INDEX` /
`REINDEX` 已推进结构下界，重建前的目标点明确拒绝。等值/范围/删除后点查各有
用例，`EXPLAIN` 会显示 `IndexScan ... [AS OF LSN n]`。

2026-11-27 ① P2 VACUUM 保留水位：`VACUUM [table] RETAIN LSN n` 强制走保
RID 的在线回收，额外保留目标点仍可见的版本；结构下界持久化到 `n`，不再
无条件抬到 `wal.next_lsn`。目标必须落在 `[floor_lsn, latest_commit_lsn]`，
越界分别报“早于/晚于”；VACUUM 结束后仍可 `AS OF ... LSN n`，重开也保持。
当时默认全量 1651 例。

2026-11-27 ① P0 持久提交账本：新增 `commit-ledger.bin`（定长二进制、原子替换、
fsync），默认保留最近 100000 条提交；checkpoint 固定为“写账本 → 推进
`checkpoint_lsn` → 裁 WAL”，写账本失败则不推进、WAL 保留可恢复记录。恢复时
合并账本与 WAL 中全部 COMMIT，`SHOW COMMIT LOG` 不再因 checkpoint 清空。
历史窗口拆成持久化的结构下界（VACUUM/DDL，meta offset 48）与账本下界
（最老保留提交），checkpoint 不再阻断历史读；目标点可以早于 checkpoint。
VACUUM/DDL 下界跨重启保持。当时默认/并发全量各 1647 例。

2026-11-27 ① P0 账本纳入基准备份与副本：`backup` / `backup_stream` 在
`backup_end` 前用 `ledger_chunk` 分块发送 `commit-ledger.bin`，客户端 CRC
校验后原子落盘；页级增量备份携带最新账本，`rebase_from_server` 替换数据
文件时同步替换账本。副本应用 `COMMIT` 时登记提交 LSN，每批应用后重写
账本，因此副本的 `SHOW COMMIT LOG` / AS OF 覆盖基准备份之后的新提交。
新增基准备份历史读与增量重建账本 2 例；默认全量 1656。

2026-11-27 Step 4 文件级空间回收：`DiskManager` 在元数据页 offset 56 起维护
空闲页表（u32 count + 最多 1008 个 u32），`allocate_page` 优先复用、
`release_pages` 提交后登记、`truncate_free_tail` 从文件尾截连续空页。
离线 VACUUM 把重排后的链尾空页摘链并登记，`BPlusTree.collect_pages` 收集
旧索引树、`CatalogStore.save` 释放非 schema 版本的旧目录中间根页，统一进
`Transaction.freed_pages`；COMMIT 成功后才 `BufferPool.drop_pages` +
`release_pages`，ROLLBACK 直接丢弃登记。`Database.close()` 先 checkpoint
再截尾，避免恢复用旧 WAL 把已截页扩回。空闲表是提示性结构：释放时把页头写成 FREE，恢复 redo 后
`validate_free_list` 按页头剔除陈旧项；崩溃丢失或溢出链损坏只泄漏空间，
不会把活页交给分配器。新增 12 例空间回收测试；
默认全量 1668。

2026-11-27 元数据页缓存一致性：page 0 被 BufferPool 缓存后，整页刷盘/淘汰
会把 `DiskManager._persist_meta` 刚写下的 `next_page_id`、`checkpoint_lsn`、
历史下界和空闲表覆盖回旧快照（实测 flush 后 next_page_id 从 3 回退到 1）。
新增 `write_meta_page`：写 page 0 前用内存 meta 字段叠加快照，只保留
`catalog_root`；`flush_page` 与 LRU 淘汰两条路径都走它。新增 1 例回归，
默认全量 1669；并发 1668 + 1 skipped。

2026-11-27 并发写模式显式事务 VACUUM 门禁：整事务回滚走逻辑可见性、堆页/
B+ 树页不记物理原像；事务内 VACUUM 一旦重排页链、回收死版本，`ROLLBACK`
无法还原（实测 40 行表 `BEGIN→DELETE→VACUUM→ROLLBACK` 只剩 1 行）。
入口在 `logical_abort` 且非自动提交事务时返回 `0A000`，先 COMMIT/ROLLBACK
再单独 VACUUM；自动提交 VACUUM 仍走在线/离线路径。新增 1 例门禁回归，
并把在线 VACUUM 崩溃用例改为自动提交。默认全量 1671；并发 1669 + 2 skipped。

2026-11-27 Windows 提交账本替换重试：副本读账本与 checkpoint 重写并发时，
`os.replace` 可能被杀毒/索引短暂锁住目标文件（`WinError 5`）。账本写入改为
8 次线性退避重试；一次瞬时锁失败不再让整库回归红。新增 1 例重试回归，
默认全量 1671。

2026-11-27 ALTER shadow heap 旧堆页回收：`ALTER COLUMN TYPE` / `DROP COLUMN`
把可见行写入新堆页链并切换根页后，旧链不再被目录引用；此前旧索引页会进
`freed_pages`，旧堆页却永久泄漏。新增 `HeapFile.collect_pages()` 只读遍历
`root_page` 的 `next_page` 链（带环检测）；两条 shadow 路径在切换根页后把
旧页登记进 `txn.freed_pages`。DDL 开始时历史下界已前移，旧页不再供 `AS OF`；
回滚丢弃登记并由 WAL 原像恢复旧根。实测 160 行 900B 表 `DROP COLUMN` 释放
41 页，后续 160 行插入复用空闲页、文件不再增长。新增 DROP/TYPE 各串行+
并发 4 例回归，默认全量 1675；并发 1673 + 2 skipped。

2026-11-27 DROP TABLE/INDEX 旧页回收：删除目录项后，表的堆页链与索引树页
不再被目录引用，却未登记 `freed_pages`，提交后永久泄漏（实测 160 行 900B
表带索引：`DROP INDEX` 前 126 页、空闲 1，删除后空闲仍只有 0；`DROP TABLE`
同样）。新增 `_collect_table_pages` 收集堆页与全部索引树页，`DROP TABLE`
删除目录项前、`DROP INDEX` 删除索引前登记；提交后复用，回滚随目录撤销
丢弃登记。修复后 `DROP INDEX` 释放 81 页、`DROP TABLE` 释放 122 页，新建
表优先复用旧页。新增 DROP TABLE/DROP INDEX 各串行+并发 4 例回归（含回滚
不释放），默认全量 1679；并发 1677 + 2 skipped。

2026-11-27 回滚事务新分配页回收：事务内 INSERT 新开的堆页、B+ 树分裂页与
目录新链页，ROLLBACK 后没有任何结构引用，却从未登记释放；实测 160 行 900B
表回滚后文件仍停在 102 页、空闲 0。`BufferPool.new_page` 接 `owner` 事务，
把页号记进 `txn.allocated_pages`；`abort` 仅在“本事务开始后没有别的提交、
且回滚时没有别的活跃事务”时把这些页写回空闲表。任何重叠都保守跳过：别的
写事务可能已把这些页挂进自己的链，提前复用会让已提交结构指向被覆盖页。
并发写模式的逻辑回滚不恢复页链，因此不启用；手动重叠用例覆盖两条保守门禁，
串行回滚 160 行后空闲 100 页、重插不再增长。默认全量 1685；并发 1683 + 2
skipped。

CI #387 在 `014cceb` 上五个 job（Ubuntu/Windows 3.12/3.13 + Concurrent
DML）全部 Success，9m38s。

2026-11-27 空闲表溢出兜底：page 0 的空闲页数组容量固定 1008，`release_pages`
在数组满后直接丢弃剩余页号，页头虽是 FREE 却无人知道，进程内也不能复用。
实测 4200 行、900B 填充表 `DROP TABLE` 后空闲计数仍只有 1008，而实际已释放
1050 页，42 页立即泄漏。`DiskManager` 新增进程内 `_overflow_free`：数组满后
多出的页进入该列表，`allocate_page` 在数组空后继续弹溢出页，
`truncate_free_tail` 用“数组 + 溢出”并集识别文件尾并把剩余项回填数组；
`free_page_count` / `free_page_ids()` 也返回合并结果。修复后同一场景
`free_page_count` 为 1050；该实现的内存列表不持久化，重启后回到 1008（随后
#43 换成持久化链），且若文件尾仍有目录活页，截尾不会搬移活页，文件可能仍
不缩短。新增 1 例溢出页优先复用回归、改写容量溢出用例为“复用 + 截尾”；
默认全量 1687 通过（167.92s），并发 1685 通过 + 2 skipped（177.14s）。

CI #388 在 `f571dee` 上五个 job（Ubuntu/Windows 3.12/3.13 + Concurrent
DML）全部 Success，5m24s。

2026-11-27 持久化空闲表溢出链：#42 的内存列表解决了进程内复用，但重启后
42 个溢出页仍会丢。page 0 offset 60 原本空着，新增
`META_OFF_FREE_OVERFLOW` 单头指针；数组满后释放的页写成 FREE，并用页头
offset 8 的 `next_page` 串成单向链。`allocate_page` 在数组空后从链头弹出，
`release_pages` 把新页压到链头，`truncate_free_tail` 用数组+链并集识别文件尾
并把剩余节点重建成链，`validate_free_list` 在恢复后按页头过滤并只在实际
丢弃节点时重建。头指针随 `_persist_meta` / page 0 叠加写盘，`release_pages`
只在溢出链变化时多写一次 page 0；链页写失败或头指针未落盘只会让对应页在
重启后泄漏，不会复用活页。版本号不变，旧文件的 offset 60 为 0，自然表示
空链。实测 4200 行 900B 表 `DROP TABLE` 后关闭仍是 1053 页（目录活页挡住
文件尾），但重开 `free_page_count` 从 1008 变为 1050、链头指向 1050。新增
2 例（溢出链跨重开复用、陈旧溢出头页复核）；默认全量 1689 通过
（170.18s），并发 1687 通过 + 2 skipped（169.53s）。

CI #389 在 `0316c5d` 上只有 Windows 3.12 失败：两个同步复制 campaign 用例
（`test_end_to_end_commit_waits_for_the_majority`、
`test_sync_commit_waits_for_a_pushed_follower`）都在 `promote_with_quorum`
拿到 1/3 票。预投票已通过、正式投票的单个 RPC 响应排到 0.5s 之外，不是多数派
真的不可达；其余四个 job 全绿。`b54edea` 把测试集群的 `QuorumNode(timeout=...)`
从 0.5s 放宽到默认 2s，仍保留“不可达 peer 快速失败”的语义。CI #390 在该提交上
五个 job 全部 Success，6m38s；测试数不变，仍是 1689。

2026-11-27 溢出链损坏防护：`_replace_overflow_chain` 先逐页改写 `next` 再写
page 0 头，崩溃可能停在中间，留下环或越界指针。旧遍历遇到环只“停下”，
`validate_free_list` 看到已走通前缀都是 FREE 就不会重建；把数组和环内页都
分配完后，头指针会落在已分配页上，下一次 `allocate_page` 把活页再发一次。
修法：`_walk_overflow_chain` 返回“是否走到链尾”，`_load_overflow_chain` 不完整
时把计数清零并标 `_overflow_trusted=False`；`validate_free_list` 用完整标记
强制把已走通前缀重建成线性链；`allocate_page` 在未校验前拒绝从链取页、头页
页型不是 FREE 时直接清链并扩展文件。新增 2 例（环在 validate 后重建且不重复
发页、validate 前直接分配只扩展文件）；默认全量 1691 通过（168.45s），
并发 1689 通过 + 2 skipped（174.76s）。CI #391 在 `37208db` 上五个 job
全部 Success，6m07s。

2026-11-28 在线 VACUUM 摘尾部空页：`vacuum_online` 的 `_reclaim_empty_pages`
已经把整页死链重置并移到链尾，但没有调用 `_release_empty_tail`，空页仍留在
堆链里。实测 200 行 900B 表全部删除后，在线 VACUUM 释放 50 页空闲表项，
文件关闭仍是 53 页。改为在线回收后同样摘掉链尾空页：根页保留，其余空页
改前一页 `next`/`last_page` 并登记 `freed_pages`，提交后进空闲表；关闭时
文件缩到 3 页。在线模式仍不搬移中间非空页、不改变存活行 RID。更新原空页
复用用例为“页从堆链摘掉、旧索引项不命中新槽位”，崩溃恢复用例改为断言
链尾不再是空页。新增 1 例；默认全量 1703 项通过（173.80s），并发 1701
通过 + 2 skipped（170.27s）。CI #398 在
`8702815` 上五个 job 全部 Success，6m27s。

2026-12-01 CI 收敛：`#406`–`#413` 全绿。陆续推送的七片（`475ddfe` 的 Windows
崩溃副本复制、`eae724c`、`dca87f6`、`2ee4290`、`5bd1e10`、`104f136`、`ffc7b94`、
`e42af10`、`d5b2544`）在 GitHub Actions 上依次 Success，五个 job（py3.12/3.13 ×
ubuntu+windows、Concurrent DML ubuntu）没有新的失败面：`#407`(eae724c)、
`#408`(2ee4290)、`#409`(5bd1e10)、`#410`(104f136)、`#411`(ffc7b94)、
`#412`(e42af10)、`#413`(d5b2544) 全部 conclusion=success；`#405`/`#404` 上那个
Windows 复制测试的失败已由 `475ddfe` 修掉，之后没有再复发。VM 侧无法下载 job
日志（403，无 token），结论按 run 的 conclusion 与 annotations 记录。

2026-12-06 两条线合并：`lumendb check` 只留一个，目录版本链检查并入 `integrity.py`。
本片（VM 线）先写了一个只读的 `lumendb check`（`lumendb/engine/health.py`：目录
版本链、空闲表、表/索引根页），Cherry 线（Windows，10 个提交：异步提交、页 diff
块级扫描、掉电模糊测试、`lumendb/integrity.py` 的数据库版 fsck）也做了一个同名
命令，且深得多——B+ 树结构不变量、索引↔堆一致、唯一键重复、外键悬空、空闲表
非法项/活页、提交账本单调性，报告指名道姓到表/索引/行，并已挂进掉电模糊测试
（每次断电恢复后都跑一遍）。撞名不能留两个入口：保留 Cherry 的 `integrity.py`
作为唯一 `check`，把本片的目录链判据作为第 8 节并进去，新增
`catalog.root_range` / `catalog.version_order` / `catalog.version_link` /
`catalog.version_page` / `catalog.version_shared_page` / `catalog.payload`
六个失败码，`--deep` 由本片提供（默认只解当前版负载，`--deep` 解整窗）。删掉
`lumendb/engine/health.py` 与本片的 `cmd_check`/parser，测试从
`tests/unit/test_cli_check.py` 换成 `tests/unit/test_integrity_catalog.py`
（11 例：干净库、`--deep`、含空闲页的库、CLI 两条，以及表根页越界、索引根页越界、
两版共用页、`previous_root` 对不上、版本号不递减、负载解不出六类注入损坏）。
运维手册把本片原先的第 6 节并进 Cherry 的 4.9，并补上目录链失败码表与
"看到 `catalog.version_shared_page` 先别写库"的口径。

2026-12-05 每条语句的 AS OF 扫描：一次就够，而且能更便宜。`_run_locked` 用
`_contains_as_of` 挡住“显式事务内 AS OF”与“写语句带 AS OF”，但同一条语句里
它被**调了两次**，实现还是 `dataclasses.fields` + 逐字段 `getattr` 的老写法。
改成先算一次、两个判断共用，扫描本身改为直接遍历实例 `__dict__`：`CREATE
TABLE` 形态 12.9µs → 6.9µs，宽 `SELECT`（JOIN + 多条件）31.8µs → 15.5µs，
再加上少扫一遍，每条语句在这条路径上的开销约为原来的四分之一。语义没动
（嵌套子查询、CTE、集合运算、EXPLAIN、INSERT ... SELECT 里的 AS OF 仍能
找到），新增 `tests/unit/test_as_of_scan.py` 16 例：8 种“没有 AS OF”的
语句不许误报、7 种嵌套形态必须找到、外加一条“单次扫描 < 100µs”的开销预算。

2026-12-05 两条被否掉的写路径提速（留档，避免重复试）。①**表 JSON 按对象
身份缓存**：`_encode_payload` 每版把所有表重新 `to_json`，逐条建表时是
O(表数 × 版本数)。缓存后编码 5.9ms → 2.8ms（一千张表），一千次建表手工
基准 15.15s → 10.13s、页数不变。但 `TableDef.to_json` 里含 `root_page`/
`last_page`/`row_count_hint`/`column_stats`/`stats_rows` 这些**非 DDL 也会
在原地改**的字段，`ALTER` 又是原地改列对象（`table.columns.append`），身份
判定根本不是新鲜度判据。补了“非纯新增 DDL 一律清缓存”后，`ANALYZE` 直接改
`stats_rows`/`column_stats` 仍然绕过失效，全量跑出 144 个红（`stats_rows`
持久化成 -1）。结论：要么让每次持久化都重算（等于没缓存），要么把表定义
改成不可变对象——后者是结构性重构，不在这一片。**回退，不入库。**②**目录
负载压缩从 zlib 9 档降到 6/7 档**：一千张表 525KB 负载 11.0ms → 7.2ms，但
压缩后字节 12.9KB → 13.1KB，边界上的版本多占一页，一千版建表 2182 页 →
2211 页（+1.3%）；7 档 2194 页。文件体积是本阶段的主指标，**保持 9 档**。

2026-12-05 目录增量编码：量出“每版一页”的地板，放弃。`SHOW STORAGE` 已经能
证明目录历史是主要膨胀源（300 表 300 版：325 页里 324 页是历史目录），下一步
自然想到“每版只存与上一版的差”。实现走完过两版：①差值相对“最近一次整份”
算，base 固定不动 → 补丁随版本累积，最后退回整份；②base 改成“上一版”、把
`delta_depth` 写进 64 字节链头（`store.encode_chain_header` 第 25 字节，
老页该位是 0，正好等价于“整份”）→ 补丁确实只有一张表的增量。两版都验证了
历史逐版还原与重开一致，但 300 表 300 版的库始终是 302 页（历史 301 页），
**和整份编码一模一样**。原因是页是最小分配单位：一条目录链再短也要占一页，
一版一条链就是“一版一页”，压缩与增量只能减少页内字节、减不掉页本身。要真正
降页，只能把多版打进同一条链（追加式版本段），那是存储格式大改，风险与收益
不成比例，本阶段不做——维持“限版本数 / 按页预算 / 显式裁剪 + 截尾”这条线。
两次实验均已回退，未入库。

2026-12-05 页预算的两个兜底点：`CHECKPOINT` 与关库。前面几片把“按页预算裁剪”
做成了“写下一版时顺手收”，但它有个现实漏洞：批量建完表的库如果再也不做结构
写，历史目录就一直停在超预算状态——`--catalog-history-bytes` 看着生效了，
`SHOW STORAGE` 里 `catalog_history_pages` 却一直高于预算，只能靠人记得敲
`VACUUM CATALOG`。改成在运维本来就会经过的两个点兜底：①`CHECKPOINT` 提交
之后按预算收一次，`notice` 里报“保留 N 版、回收 M 页、水位 F”；②`close()`
在 abort 掉所有活动事务、排空读者之后、`flush_all()` 之前收一次，这样裁剪
写的链头不会被已冲掉的页盖住，紧接着的搬迁与截尾能把省下的页真正还给文件。
实测 200 表无预算建库（201 页 / 200 版），带 `--catalog-history-bytes 65536`
打开后什么都不写直接关库：17 页 / 16 版，水位 185，200 张表全在；同场景
`CHECKPOINT` 当场从 100 版收到 16 版。仍然只收不放、至少留一版，读水位以下
版本照旧报“已被裁剪”；只读副本与“预算没超”两种情况都是零动作。新增 6 例。

2026-12-05 按预算裁历史也要排空读者。上一片把 `SHRINK` 形态排进
`exclusive_guard` 之后，同一条链上还剩一个洞：配置了 `--catalog-history-bytes`
时，`CHECKPOINT` 会裁掉整条旧目录链（页进空闲表、随时被复用），而这条语句
在并发模式下走的是 `read_guard` 轻门——读者正拿着某个历史版本扫页时，页可能
已经被改写。修法是把“配了预算的 `CHECKPOINT`”也算进需要读者独占的集合，
由派发处统一走 `exclusive_guard`。这里踩了一个自锁坑：最初在
`_enforce_catalog_page_budget` 里再套一层 `exclusive_guard`，但该线程自己已经
是登记过的 reader，`while self._readers` 永远等不到 0——用例直接挂死。正确
做法是“派发时决定、执行时不再加锁”，close() 路径不需要额外门（它已经置
`_no_readers` 并排空读者）。新增一例：主线程握着 `read_guard` 时 `CHECKPOINT`
不能裁历史（0.3s 内未完成），释放后 15s 内完成且真的收到 16 页以内。

2026-12-05 SHRINK 必须先排空读者：并发读的库上缩文件会打穿。写
`CHECKPOINT SHRINK` 时顺着守卫链复核了一遍：`_STRUCTURAL_STATEMENTS` 只有
`Vacuum`/`Truncate`/两个 `ALTER`，而 `VACUUM CATALOG ... SHRINK` 与
`CHECKPOINT SHRINK` 都走轻门——并发写模式下 DML/读只登记 `read_guard`，
于是“另一个线程正在扫页，这边已经 drop 缓存 + 搬迁 + 截短文件”是可能的：
读者手里留着旧页号，轻则读到复用后的内容，重则在文件截短后越界。
`_shrink_after_commit` 原来只挡 `active_xids`，而只读事务没有 xid，挡不住。
修法是把“要搬页/截文件”的语句（`Vacuum`/`VacuumCatalog`/`Checkpoint` 的
`SHRINK` 形态）统一按结构性写走 `exclusive_guard`：先置 `_no_readers` 挡住
新读者，再等在途读者退出。新增一例用真线程验证：主线程握着 `read_guard`
时 `VACUUM CATALOG TO 4 SHRINK` 不能开始（0.3s 内未完成），释放后 15s 内
完成且无异常——这条用例在修之前是红的，修完才绿。

2026-12-05 `CHECKPOINT SHRINK`：让维护动作当场缩文件。上一片把页预算挂到
`CHECKPOINT` 与关库之后，剩下一处割裂：`CHECKPOINT` 收掉的页只进空闲表，
文件长度要等关库才降；而“目录历史在涨”的库往往没有大表可 `VACUUM FULL`，
能缩的只有那条历史链。于是给 `CHECKPOINT` 加可选 `SHRINK`：先按预算裁历史
（上一片的逻辑），再走 `VACUUM ... SHRINK` 同一条截尾路径——推进 checkpoint、
把压在尾部的目录链搬到空闲表低页、截掉尾页。实测 100 表 / 100 版的库带
64 KiB 预算：`CHECKPOINT SHRINK` 一次从 101 页降到 17 页（保留 16 版、水位
85），notice 同时给出“保留/回收/水位”和“已物理回收 N 页”，不关库重开仍是
17 页、100 张表齐全。没配预算时不做任何裁剪，notice 明说“文件未缩：尾部没有
连续空闲页（也没配 --catalog-history-bytes，目录历史不动）”，不让人误以为
命令没生效。事务里执行 `CHECKPOINT SHRINK` 直接 0A000：缩文件要在提交前换掉
文件长度，和 `VACUUM CATALOG ... SHRINK` 一样只允许自动提交。语法上 `SHRINK`
不是保留字（表和列照样能叫 shrink）。新增 6 例。

2026-12-05 租约降级用例的等待上限：CI 的 Windows runner 上偶发
`test_promote_with_quorum_steps_down_on_lease_loss` 失败（3s 内没观察到主库切回
只读）。这条路径本身是安全的——写路径上有 `LeaseFence`，每笔写都重读租约，
租约一释放就拒绝写，不等 keeper；失败的是“物理降级”的观察窗口：keeper 每
0.05s 才轮询一次，而 `Lease.renew` 抢锁最长会等 `lock_timeout`（5s），3s
本来就短于它。把等待上限放到 12s，并在断言里带上 `keeper.last_error` 与
服务状态，区分“没起来”和“太慢”；同类“等后台线程”的用例（租约续租、
写围栏、仲裁提交、同步复制）统一从 2–3s 放到 8s。测试从 1763 涨到 2769，
是因为同步时并入了另一条工作线的用例（重放交错、ANALYZE notice 等）。

2026-12-05 `lumendb storage`：把空间账做成不写 SQL 也能看的入口。前几片把
`SHOW STORAGE` 补到十五项，但要用它得先起 shell 或 `exec` 一条 SQL；运维视角
更需要“打开目录 → 看结论 → 照着建议敲下一条命令”。新增子命令读同一份报告，
分「文件」「目录」两段打印（页大小/页数/字节数、最高活页、空闲页、溢出页、
尾空闲页；表数、目录页、版本数、历史页、水位、生效上限、页预算），末尾
`[建议]` 按状态翻译成命令：历史超过预算 → `VACUUM CATALOG TO n SHRINK`；
有尾空闲页 → `VACUUM ... SHRINK`；最高活页不到文件一半 → `VACUUM FULL <表>
SHRINK`；都没有就说“文件大小已经贴着数据量”，不硬凑建议。`--json` 给脚本用。
目录不存在返回 2 而不是抛栈。顺手修掉一个真实矛盾：只读副本上 `SHOW STORAGE`
报“只读副本拒绝写入”，而提示里写着“SHOW 可以执行”——原因是纯读名单在
`Database` 和 `Executor` 各抄了一份，`ShowStorage` 只进了其中一处。改成在
`sql/ast.py` 里按类名自动收集（`Query`/`Select`/`Explain` + 所有 `Show*`），
两处共用，以后新增 SHOW 不必再同步第二份名单；用例直接断言“每个 `Show*` 类
都在三份集合里”，把漂移变成红灯。新增 9 例。默认全量 1757 项通过（169.33s），
并发 1754 通过 + 3 skipped（169.12s）。

2026-12-01 版本清单默认有界：`SHOW CATALOG VERSIONS` 的读取代价与表数相乘。
上一片把它做成可读数之后才发现这条命令自身的悬崖：每行都要解压那一版目录才
能列出表名，整窗输出体量是“版本数 × 表数”。实测 1000 表 + 1000 版的库，
`SHOW CATALOG VERSIONS` 一次 4.29s，第二次 4.08s——整窗投影远超
`--catalog-history-cache-bytes`（默认 16MB），`_build_history_snapshot` 判定
“装不下就整体放弃”，于是每次调用都重解压 1000 份负载，缓存完全失效。改法
是给默认输出上界：不带 `LIMIT` 时只给最近 100 版，`tag` 写成
`CATALOG VERSIONS 100 of 1000` 并在 `notice` 里说明“更多用 LIMIT n、要全部
用 LIMIT ALL”；要整窗必须显式 `LIMIT ALL`，代价由调用方自己承担（实测仍是
3.8s）。显式 `LIMIT n` 的语义一字不改——`LIMIT 0` 依旧返回空且 `tag` 是
`CATALOG VERSIONS 0`，截断提示只在“因为默认值而少给”时出现，否则会和用户
自己的选择混淆。同场景默认调用从 4.29s 降到 0.62s；小 schema（几十张表）的
整窗查询本来就在毫秒级，行为只是多了个显式开关。新增 1 例（130 版：默认 100
行、tag 与 notice、`LIMIT ALL` 给 130 行且无 notice、`LIMIT 5` 仍按最新在
前）。默认全量 1748 项通过（146.11s），并发 1745 通过 + 3 skipped（151.39s）。

2026-12-01 目录窗口可读数：水位、生效上限与预算。前几片把历史目录做成可裁剪，
但“为什么这一版读不到”仍要靠猜：`SHOW STORAGE` 只有 `catalog_versions` 和
`catalog_history_pages`，用户看到 `SHOW COLUMNS ... AT CATALOG VERSION 3` 报
“表在版本 3 不存在”时，分不清是那一版本来就没有这张表，还是已经被裁掉。
`Catalog.storage_report()` 补三项：`catalog_history_limit`（当前**生效**上限，
页预算可能把它压得比配置值小，和 `--catalog-history-limit` 不是一回事）、
`catalog_history_floor_version`（还能按版本读的最老一版，即链头里的水位）、
`catalog_history_budget_pages`（页预算，0 = 未设）。同时给 `Catalog` 加了
`history_floor_version` / `history_limit` 两个只读属性，版本定位失败时先和水位
比一比：低于水位就报“catalog 版本 3 已被裁剪”，`detail` 里写清当前窗口范围
（水位..最新版）和生效上限，`hint` 指向 `SHOW STORAGE` 的水位字段与调大
`--catalog-history-limit/--catalog-history-bytes` 的做法；只有落在窗口内却真没
这张表时才用原来的“不存在”。新增 1 例（空库与 12 个 DDL 后的三项水位一致、
`SHOW CATALOG VERSIONS` 首行等于水位、水位以下报“已被裁剪”、窗口内仍可读）。
默认全量 1747 项通过（147.93s），并发 1744 通过 + 3 skipped（146.07s）。

2026-12-01 裁剪后当场截尾：`VACUUM CATALOG ... SHRINK`。上一片能把历史目录
裁掉，但回收出来的页只进空闲表：在线库的 `page_count` 不降，要等关库截尾或
另找一张表跑 `VACUUM ... SHRINK`。给它加上 `SHRINK` 后缀，复用
`Database._shrink_after_commit` 那条已经验证过的路径（先 checkpoint，再把压在
尾部的目录链搬到空闲表低页并驱逐缓存，最后截尾；有别的未提交事务或页被 pin
时保守跳过），于是裁剪和缩容变成一条语句。实测 60 张表、61 页的库
`VACUUM CATALOG TO 3 SHRINK` 当场降到 4 页，`notice` 里报“已物理回收 58 页
（237568 字节）”，60 张表与 schema 完好，重开仍是 4 页。解析上顺带修掉上一片
留下的歧义：`VACUUM catalog SHRINK` 从前会被当成表名 + SHRINK，现在
`_at_catalog_keyword` 也认 `SHRINK`，所以 `VACUUM CATALOG SHRINK` 是目录裁剪，
要给真叫 catalog 的表做 VACUUM 就只能写成不带 SHRINK 的形式（已在
`docs/sql-support.md` 注明）。新增 2 例（不重开就缩到 6 页以内且数据完整、
显式事务里带 SHRINK 仍报 0A000）。默认全量 1746 项通过（145.52s），并发 1743
通过 + 3 skipped（151.31s）。

2026-12-01 运行期目录裁剪：`VACUUM CATALOG [TO n]`。上一片的页预算只在
“写下一个版本”时生效，而真正需要省空间的时机往往相反——批量建完三百张表，
库正闲着，没人再改 schema，历史目录就那样占着。新增语句按目标页数（省略时
用 `--catalog-history-bytes` 的预算）当场把窗口压小：按平均页数算出目标版本数
（只收不放、至少一版），重写**当前版本链头**里的 `history_floor_version`，
再走一次 `_prune_history` 把水位以下的整链登记进 `txn.freed_pages`；旧链头
本身也进空闲表（`retain_old=False`），所以回收页数比“被裁掉的版本数”多一。
只重写链头这一点是必须的：水位存在链头里，不重写的话重开库时 `_rebuild_window`
会拿着旧水位继续沿着已释放的 `previous_root` 往下读，可能读到被复用的页。
它只改历史窗口、不改 schema，所以和 TRUNCATE/REINDEX 一样不新增版本号；回滚
要按页原像还原，因此与 `VACUUM ... SHRINK` 一样只允许自动提交，显式事务里
报 0A000。解析上有个坑：`CATALOG` 不是保留字（表可以叫 catalog），所以按
“后面紧跟 TO / PAGES / 语句结束”来识别，`VACUUM catalog SHRINK` 仍是表名，
只剩 `VACUUM catalog` 单独一条会被当成目录裁剪——已在 `docs/sql-support.md`
里写清。实测 300 个 CREATE 的库（325 页，其中历史目录 324 页）
`VACUUM CATALOG TO 8` 一次回收 318 页、保留 4 版，语句本身 <0.1ms；关闭重开
后文件从 325 页降到 9 页，300 张表与 schema 全在。新增 5 例（裁剪并回收、
配置预算下幂等、`TO` 覆盖配置、无预算/显式事务报错、至少留一版）。默认全量
1744 项通过（144.66s），并发 1741 通过 + 3 skipped（146.36s）。

2026-12-01 目录历史按页预算裁剪：`--catalog-history-bytes`。上一片把目录
版本账做成了可读数，读数本身就很刺眼：300 表 + 300 个版本实测文件 325 页，
其中 324 页全是历史目录链，当前目录只有 1 页。版本数上限（默认 1000）管不住
文件大小——目录越厚，单版链越多页，1000 版能把文件撑到几万页，而调小
`--catalog-history-limit` 是个一次性决定，改小之后再想调大就得重新积累历史。
新增页预算：`Catalog(history_page_budget=...)` / `Database(catalog_history_bytes=...)`
/ CLI `--catalog-history-bytes`（默认 0 = 只按版本数）。做法是在写下一版**之前**
按保留窗口的**平均页数**换算"预算能养几版"，把生效上限压到
`min(版本数上限, 预算 // 平均页数)`，下限始终留一版，再用这个生效上限推出
`history_floor_version` 写进本版链头——所以链头里的水位和实际保留的窗口永远
一致，重开库重建窗口不会顺着已经释放的 `previous_root` 往下走。用平均值而不是
逐版累减，是为了让窗口能自己长回去：目录变薄（DROP 掉一半表）后单版页数下降，
预算换算出的上限变大，窗口随之后续 DDL 自然变宽；如果只做 "超了就减一"，
第一次收紧就会永远卡在一版。踩到的两个坑都值得记：(1) `_window` 只在读路径
被填，纯写入的批量建表库压根不读历史，于是预算完全不生效（120 版全留），
修法是在预算检查里发现窗口为空就按当前链重建一次，之后每次写版本自动续上，
稳态不再走这条路径；(2) 最初的实现顺手把 `_version_count` 一起压到新上限，
结果 `persist` 里 `version_count > history_limit` 永远不成立、裁剪根本不触发，
窗口一直留着 120 项而水位已经报到 120——去掉那行，让计数继续单调增长、只由
上限决定弹窗数量。实测 300 个 CREATE：不设预算 325 页 / 300 版；64 KiB 预算
（16 页）→ 20 页 / 8 版；256 KiB 预算 → 68 页 / 32 版，建表耗时 1.29s 基本不变
（1.25~1.29s），重开后页数、版本数、300 张表全部一致。新增 4 例（预算压住
窗口且窗口内历史 schema 仍可读、预算宽松时退回版本数上限、预算 0 保持旧行为、
负值报错）与 1 例 CLI 接线（`--catalog-history-bytes` 一路接到
`Catalog._history_page_budget`，不足一页按一页算）。默认全量 1739 项通过
（145.49s），并发 1736 通过 + 3 skipped（146.52s），`audit --fast`（393 条、
失败 0）与 `gates --skip-tests` 均通过。

2026-12-01 版本页数与搬迁前提：`SHOW CATALOG VERSIONS` 加 `pages`/`bytes`
两列，`SHOW STORAGE FROM table` 加 `free_below_heap_pages`。上一片把目录版本
历史的总页数暴露出来了，但看不到是哪一版贵、也看不出 `VACUUM FULL` 到底有
没有可能搬：`SHOW CATALOG VERSIONS` 每行只有对象数和创建时间。改动是
`CatalogStore.save` 返回写出的页数（本来就知道），窗口条目多存一个 `pages`
——写版本时直接用返回值，打开库时在重建窗口那一次遍历里数，`_rebuild_window`
之后不再为列清单额外扫页；普通 DML 换根时同步更新窗口头与整窗投影头部的
页数，避免缓存里的数字落后一版。版本清单因此多出 `pages`/`bytes` 两列
（列序：版本、表名、视图名、对象数、pages、bytes、创建时间），
`catalog_history_pages` 与逐版页数之和可直接对上。表级账同时给出
`free_below_heap_pages`：`VACUUM FULL` 只在"低位空闲页不少于打包页数上界"
时才搬，这个数就是前提的一半，配合 `heap_pages` 能预判要不要先 `DROP` 点东西。
新增 2 例（逐版页数与 `catalog_history_pages` 对账、DROP 左侧表后
`free_below_heap_pages` 涨到不少于 `heap_pages`），并同步一个按列序取
`created_at` 的老用例。默认全量 1734 项通过（142.02s），并发 1731 通过
+ 3 skipped（146.70s）。

2026-12-01 目录版本账：`SHOW STORAGE` 补 `catalog_pages`/`catalog_bytes`、
`catalog_versions`、`catalog_history_pages`/`catalog_history_bytes`。前几片把
“文件为什么不缩”归到中间空洞和尾部活页，但真正的大头可能是目录版本历史：
300 表 + 200 个版本实测文件 225 页，其中当前目录链只有 2 页，各版本目录链
合计 223 页（约 91% 的文件），而 `SHOW STORAGE` 原先完全看不见这块。
`Catalog.storage_report()` 按窗口逐版本调 `chain_page_ids` 数页（只走页头，
不解压负载；根页去重，窗口为空时按当前链重建一次），执行器按页大小换算字节
并把五项插进全局账；`catalog_history_bytes` 直接把“该不该调小
`--catalog-history-limit`”变成可读数。开销可接受：300 表 200 版实测
`SHOW STORAGE` 2.3ms，命令本身仍是只读、不扫数据。新增 2 例（空库与
窗口 3 的版本账、关闭重开后一致；80 表时历史合计明显大于当前链）。默认全量
1732 项通过（142.83s），并发 1729 通过 + 3 skipped（143.43s）。

2026-12-01 中间空洞回收：`VACUUM FULL`。前几片做的都是"尾部"——关闭截尾、
`VACUUM ... SHRINK`、目录搬迁，而普通 `VACUUM` 是原地重排（页号不变），所以
`DROP` 掉文件中间某张表留下的洞只会躺在空闲表里等下一次分配，`SHRINK` 也就
停在最高活页上（实测两张 300 行 800B 表共 156 页，`DROP` 左表后无论
`VACUUM right_t` 还是再接 `SHRINK`，文件仍是 153 页）。新增 `VACUUM FULL`：
`HeapFile.vacuum_rebuild` 把可见行流式搬进一条由空闲表低页拼成的新堆链
（旧链要等提交才进空闲表，两链不重叠，所以不必把整表物化到内存），完成后
一次性切换目录里的 `root_page`/`last_page`、旧链登记 `txn.freed_pages`，RID
整体更换故随后 `_rebuild_indexes` 重建全部索引；`root_page` 是结构性字段而
不是形状字段，所以和 TRUNCATE/REINDEX 一样不新增 catalog 版本。踩到的坑：
`allocate_page` 取全局最小空闲页，而旧链提交后才释放，于是对一张已经躺在低页
的表再 FULL 一次会把它顶到高位——连续两次 FULL 让文件从 82 页回到 153 页。
修法是加搬迁门槛：先数 `pid < 链首页` 的空闲页，门槛取
`min(旧链页数, 打包页数上界)`（新增 `HeapFile.estimate_packed_pages`，按可见
记录字节数 + 每行 8 字节槽位余量、每页可用 `PAGE_SIZE - 128` 估），不够就
退化成普通 VACUUM 原地重排，绝不往上搬。`FULL` 与 `RETAIN` 互斥（重排会丢掉
目标点仍需要的旧版本），显式事务内仍按页原像回滚。实测同一场景
`VACUUM FULL right_t SHRINK` 让文件 156 → 82 页（普通路径 153 页），300 行、
点查、重开都对。新增 5 例（中间空洞回收、索引重建+唯一约束仍生效、低位不够
时不搬、显式事务 ROLLBACK 恢复旧链、FULL+RETAIN 报错；ROLLBACK 那例在并发
模式跳过，理由与既有 VACUUM 回滚用例相同）。默认全量 1730 项通过（141.23s），
并发 1727 通过 + 3 skipped（143.66s），`audit --fast` 与 `gates --skip-tests`
均通过。

2026-11-30 并发全表扫描丢尾：`_advance_leaf` 把“本页 next 被清零”当成链尾。
读者先读到链首的快照（实测是 2 条键），写者随后把这页删空并 `_unlink_leaf`
（先改邻居指针、再把自身 next/prev 清零）；读者接着 `_advance_leaf`：拿旧
next 去 fetch 后继失败（后继的 prev 已经指回 INVALID），重读本页 next 得到
INVALID，就当成真链尾返回 None——整表扫描只产出 2 条，右边 1498 条全丢。
基线 `92bb6ac` 上单独跑 8 次仍失败 1 次，与空间回收那几片无关，是既有缺陷。
修法：新增 `_looks_unlinked(page_id)`——0 键、next/prev 都为 INVALID、且不是
根，三者同时成立才说明这页已被摘除；真链尾不会同时是 0 键，整棵空树由“根是
一片空叶”单独放行。`_advance_leaf` 三处“返回 None”的位置改成返回 `_RESTART`，
`scan_all` 收到后回链首重生、`_scan_range` 重新从 `low` 下探，两者都用已产出
的最后一个键做 `bisect_right` 跳过重复；重启上限 512 次，超了抛
`BTreeInvariantError`，绝不静默返回半份结果。确定性回归用例：400 键两页树，
读完链首快照 → 删空并由写者摘除 → `_advance_leaf` 返回 `_RESTART`、剩余 238
条能完整扫出。压力用例连跑 6 次全绿（基线 1/8 失败）；并发全量 1723 通过
+ 2 skipped（177.71s），默认全量 1725 项通过（177.60s）。

2026-11-30 运行期截尾：`VACUUM ... SHRINK`。此前文件只在关闭时缩：关闭
路径要等 Buffer Pool / WAL 都关掉才敢搬目录、截尾。新选项在语句提交后、仍握着
结构性写独占门、且没有别的活跃事务时做同样的事：先 `checkpoint`（否则恢复会
用旧 checkpoint 重放 WAL，`ensure_page` 又把页扩回来），把 page 0 与整条目录
版本链从缓存里驱逐并确认没有页被 pin，调用关闭路径同一套
`_relocate_catalog_for_truncate` 把链搬到空闲表低页，`Catalog.load()` 让内存
目录指回新链，最后按 `DiskManager.plan_tail_truncation` 复核页号集合再截。
显式事务里用法直接 0A000；还有未提交事务时保守跳过，不报错也不缩。实测
200 行表全删后 `VACUUM SHRINK` 让文件 6 → 3 页（3 页 / 12KB），不关库；
再插 50 行、关库重开都正常；把未关闭的目录整份复制出来当崩溃副本，恢复后
100 行、目录版本、页数都对。新增 5 例。默认全量 1723 项通过（177.17s），并发 1723 项通过 + 2 skipped
（177.71s）；跑出来的并发读者偶发丢尾（`test_concurrent_reader_scan_during_delete_never_truncates`）
经基线复现确认是既有缺陷，已由后一片 #58 修掉。CI #404 在 `6357140` 上因
Windows 复制崩溃副本撞锁文件失败，`475ddfe` 换成逐文件复制后修复。

2026-11-30 空间账：`SHOW STORAGE [FROM table]`。前面几轮把页回收、空闲表、
目录搬迁、关闭截尾都做了，但用户看不到“文件为什么还不缩”。新命令只读、
不扫数据：全局一行一个 metric，给页大小、物理页数、空闲页数、溢出链页数、
文件尾连续空闲页、可回收字节、最高活页；带 `FROM table` 时按页链遍历给出
堆页/字节与每个索引的页数、合计页数。实测：200 行表全删 + 在线 VACUUM 后
空闲页进表但目录链压着文件尾，`tail_free_pages` 只有 1、`free_pages` 是 3，
正好解释了“为什么不缩”；关库重开后文件页数等于 `highest_live_page + 1`、
空闲页归零。DROP 掉中间的表只会留下中间空洞（`free_pages > 0`、
`tail_free_pages == 0`）。新增 5 例。默认全量 1719 项通过，并发 1717 项
通过 + 2 skipped。CI #403 在 `92bb6ac` 上五个 job 全部 Success。

2026-11-30 目录版本清单分页：`SHOW CATALOG VERSIONS` 在版本多、表多时既
占输出又不便宜——每行都要列出全部表名，构建一次整窗投影是 O(版本 × 表数)。
加可选 `LIMIT n`：只解码最新 n 版的负载，`LIMIT 0` 返回空、负数在解析期报
“非负整数”；局部结果不进整窗快照（下次整窗遍历还要补齐，混进缓存只会让
命中判断失真），装得下且取满时才写快照。默认不带 `LIMIT` 的行为不变。
实测 300 表 / 200 版：整表 355.3ms、输出 229KB → `LIMIT 5` 12.8ms、
8.7KB（约 28 倍），`LIMIT 50` 111.7ms；160 表 / 160 版整表 13.8ms →
`LIMIT 2` 1.4ms。
新增 1 例（`LIMIT 2` 只解码 2 份负载、0 返回空、负数报语法错、局部不写缓存）。
默认全量 1714 项通过（173.43s），并发 1712 项通过 + 2 skipped（179.58s）。
CI #402 在 `ae11c26` 上五个 job 全部 Success。

2026-11-29 目录版本读取：链头 + 整窗投影缓存。历史读原先每次沿链解压
每一份目录 JSON：300 张表、200 个版本时，`SHOW COLUMNS FROM t AT CATALOG
VERSION n` 要 373ms（先走一遍 `history()`，再单独读一份负载），重复执行
`SHOW CATALOG VERSIONS` 每次约 290ms。改为三件事：①每版目录链第一页负载区
开头写 64 字节链头（`LZHD` 魔数、版本号、上一版根页、水位、创建时间），
`CatalogStore.read_chain_header` 只读第一页，走链不再解压整份负载；旧文件没有
链头时回退到解析整份 JSON，关闭搬迁按原格式重建并把 `previous_root` 改写成
新父链页号。②内存窗口 `_window` 从“只存根页”升级为版本摘要（根页/版本号/
创建时间/上一版根页/水位），`version_at_or_before`、`version_exists`、
`AT CATALOG VERSION` 的定位都不再读页。③`SHOW CATALOG VERSIONS` 的整窗投影
（表名/列名/索引名）整体缓存，装不下预算时整窗都不缓存——LRU 在“每版都看
一遍”的遍历下只会互相淘汰；上限由 `catalog_history_cache_bytes` /
`--catalog-history-cache-bytes` 控制（默认 16MiB，0 关闭），普通 DML 换根时
只改快照头部的页号。裁剪同步修正：窗口只保留可见版本，每个 DDL 回收水位
版本的 `previous_root`（刚跌出水位的下一版）整条链，缩窗时仍循环弹出。
实测 300 表/200 版：按版本查列 373.5ms → 4.2ms（约 89 倍），重复版本清单
288ms → 5ms（装得下时）；100 表/100 版重复版本清单 48ms → 0.5ms；
300 表/200 版把缓存放到 64MiB 后 298ms → 5.7ms。新增 6 例（链头信封/旧格式
回退、重开后链头仍在、定位只读目标负载、DDL/回滚使投影失效、搬迁重写链头、
装不下时不缓存）+ 1 例 CLI 接线。默认全量 1713 项通过（172.96s），并发
1711 项通过 + 2 skipped（173.65s）。

2026-11-29 目录负载压缩：每个 schema 版本都存整份 catalog JSON，表越多
单版本越大；400 张表的文件到 7074 页（约 28.3MB），1000 张表按未压缩口径
会到数百 MB。`CatalogStore` 在负载超过 4064 字节时改用 zlib（level 9）
压缩，外层加 `LZC1` 魔数 + 4 字节压缩长度；`load_at_root` 透明解压，旧文件
没有魔数时仍按原始 JSON 读。关闭时的目录链搬迁同步解压/重压缩，并按重编码
后的页数分配候选页，旧未压缩大链搬一次就能缩页。实测 100 张表 486 → 101
页，400 张表 7074 → 401 页且建表从 1.68s 降到 1.05s，1000 张表文件 3.9MB。
新增 2 例：压缩信封/旧格式兼容，以及 40 个版本 + DROP 大表后关闭搬迁缩尾、
重开历史仍可读。默认全量 1706 项通过（138.59s），并发 1704 通过 + 2 skipped
（136.71s）。CI #400 在 `e8ca3c0` 上五个 job 全部 Success，7m38s。

2026-11-29 目录裁剪稳态 O(1)：`_prune_history` 原先每次 DDL 都从当前版本
沿 `previous_root` 扫到水位，默认窗口 1000 时等于每个 DDL 读 1000 个目录
根。实测 500 个 create/drop 循环建到 1000 版只用 0.89s，越过窗口后的 50
个循环却要 1.73s（约 17ms/DDL）。`Catalog` 新增内存 `_window_roots`，按
版本从新到旧缓存保留窗口的根页；新 schema 版本插入窗口头、超出窗口时弹出
最老根并只对它的页链调 `chain_page_ids`。窗口只在重开库/回滚后的第一次
裁剪时按链重建，稳态不再扫完整链。非 schema 的 TRUNCATE/REINDEX 换根时
同步替换窗口头，避免把已释放的中间根当成最老版本。显式事务回滚会通过
undo 闭包清空窗口，下次按恢复后的当前链重建。修复后同场景越过窗口的 100
个 DDL 从 3.38s 降到 0.12s（约 28 倍）；新增 1 例用 `load_at_root` 计数钉住
“5 次稳态 DDL 读根 ≤5 次”，并覆盖 TRUNCATE 后窗口头更新与关闭页数。
默认全量 1704 项通过（131.49s），并发 1702 通过 + 2 skipped（137.34s）。
CI #399 在 `bb69f70` 上五个 job 全部 Success，6m18s。

2026-11-28 catalog 保留窗口可配置：`Database(catalog_history_limit=1000)`
新增参数并校验正整数，构造 `Catalog(..., history_limit=...)`；CLI 三个子命令
共用 `--catalog-history-limit`，默认仍是 1000。需要更快缩容或更短 AS OF
目录历史时可以调小，不需要改代码。新增 CLI 接线用例：5 个版本窗口设 3 时
`history()` 只返回 [5,4,3]，0 被拒绝。当时默认全量 1702 项通过（169.20s），
并发 1700 通过 + 2 skipped（174.42s）。CI #397 在
`1508898` 上五个 job 全部 Success，6m27s。

2026-11-28 catalog 版本窗口回收：每次真正改形状的 DDL 都新增一条目录
版本链，旧链永久保留；20 次 `ALTER` 后文件从 1 页涨到 22 页。新目录 JSON
记录 `history_floor_version`，默认只保留最近 1000 个版本（与
`history()` 默认上限一致）；新版本写入后把窗口底部之前的版本根页整链登记
`txn.freed_pages`，提交后复用。`history()` / `table_at()` 读到水位即停，
不跟随水位 payload 里已被回收的 `previous_root`；回滚恢复版本数和水位。
把 `_history_limit` 调到 3 的用例里，11 个版本只保留 [11,10,9]，关闭文件
从 11 页缩到 4 页，重开后继续 DDL 仍只保留 3 版；显式事务内 DDL 裁剪后
`ROLLBACK` 恢复原版本链。新增 3 例；当时默认全量 1701 项通过（170.26s），并发
1699 通过 + 2 skipped（176.91s）。CI #396 在
`500e3f9` 上五个 job 全部 Success，7m15s。

2026-11-28 目录版本不再为 TRUNCATE/REINDEX 增长：`bump_schema` 原先对
`_SCHEMA_CHANGING_STATEMENTS` 全部推进 `schema_version`，而 `Catalog.persist`
用同一个字段判断形状变化，导致每次 TRUNCATE 都新增一个可回溯目录版本；
重复 5 次就留下 5 条历史目录链。拆出 `_shape_version`（只在列/表/索引/视图
形状变化时递增），TRUNCATE/REINDEX 只推进计划缓存代际、不新增 catalog
版本。5 次 TRUNCATE 后 `catalog_version` 保持 1、历史只有 `[1]`，关闭文件
≤5 页。新增 1 例反复 TRUNCATE 版本/页数回归；当时默认全量 1698 项通过
（129.52s），并发 1696 通过 + 2 skipped（139.40s）。CI #395 在
`000d384` 上五个 job 全部 Success，6m10s。

2026-11-28 空闲页低页优先分配：`allocate_page` 原先从 page 0 空闲数组
`pop()` 最高页，TRUNCATE 后重建的主键索引根落到页 41，关闭时文件只能缩到
42 页（再插一行只到 6 页）。改为数组内取页号最小的空闲页；溢出链仍从链头
取。主键表场景 160 行 44 页 TRUNCATE 后插一行，关闭缩到 6 页（保留页 3 空
洞：目录搬迁先把活页复制到安全空闲页，旧根释放后不能再原地覆盖）；无索引
场景仍缩到 ≤5 页。新增低页分配与主键表缩容 2 例；默认全量 1697 项通过
（133.02s），并发 1695 通过 + 2 skipped（132.09s）。CI #394 在
`54cbbfe` 上五个 job 全部 Success。

2026-11-28 TRUNCATE 堆页回收：旧实现保留整条堆页链逐页重置，160 行 900B 表
执行 `TRUNCATE` 后文件仍 43 页。改为把页链里页号最小的旧堆页重置为空根，
其余页登记 `txn.freed_pages`，提交后进空闲表；回滚由 WAL 页原像恢复被重置页、
表快照恢复旧根，旧页不释放。没有旧页的空表才分配新根。串行/并发两例断言
160 行 43 页在关闭后缩到 ≤5 页、再插入可读；回滚用例断言 40 行、页数不缩。
默认全量 1695 项通过（133.30s），并发 1693 通过 + 2 skipped（137.63s）。
CI #393 在 `3992f7a` 上 Success，6m54s，4 个 job 全部完成。

2026-11-27 目录页搬迁缩容：`DROP TABLE` 后空闲页已够，但当前 catalog 根与
`previous_root` 历史链正好压在文件尾，`truncate_free_tail` 不搬移活页，4200 行
900B 表仍停在 1053 页。关闭时在 checkpoint、Buffer Pool/WAL 关闭后，若 catalog
链是最高活页，就把所有 catalog 版本链复制到空闲表最低页，重写链内
`next/prev/page_id` 和每个 payload 的 `previous_root`，一次性写 page 0 新根 +
已摘除的空闲表，fsync 后再释放旧页并截尾。限制：目录不在最高活页、空闲页不够
或重序列化后超过原页数时不搬，保留原行为。实测 4200 行场景 1053 → 3 页；
160 行回归用例 43 → 3 页，重开后目录为空、再建表读写正常，历史链
`previous_root` 仍能读出被 DROP 的表定义。新增 1 例；默认全量 1692 通过
（131.95s），并发 1690 通过 + 2 skipped（141.06s）。CI #392 在 `b2133b0`
上五个 job 全部 Success，6m41s。

2026-11-27 DROP CONSTRAINT 索引页回收：`ALTER TABLE ... DROP CONSTRAINT`
删除 PRIMARY/UNIQUE 约束时先 `drop_index` 再改表结构；旧索引树页没有登记
`freed_pages`，提交后永久泄漏（实测 160 行 900B 唯一约束删除后空闲页仍为 0，
文件反而多 1 页）。在 `drop_index` 前用 `_tree_for(...).collect_pages()` 收集，
成功后登记；回滚撤销目录项时丢弃。修复后同一场景释放 114 页。新增串行+
并发 2 例回归（含回滚不释放），默认全量 1681；并发 1679 + 2 skipped。

2026-11-25 修掉两个真实并发缺口：行锁前物化目标在链头未提交时误丢 RID，导致
`affected=0`；checkpoint 在锁外 fsync 可能漏掉晚到的页写；屏障最终 fsync 失败
会泄漏 BufferPool 锁。并发全量全绿、
门禁脚本 3 轮（11 项，含混合 INSERT/UPDATE/DELETE 与保存点、VACUUM 探针）、
8×1000+8×100 基准顺序 20 轮/低切换 10 轮/四进程 20 轮均 `8001/800`；
`mutation_check.py` 4/4（3 条必须变红，行锁 1 条已知冗余保持绿）。HeapPage/目录页
锁纪律还缺逐路径审计清单，因此第 4 层仍只能标 "MVP 验收"，不能标 "生产就绪"。

2026-12-07 目录版本 diff（schema 演进可读化）：`SHOW CATALOG DIFF BETWEEN <a>
AND <b>` 直接回答“这两版之间 schema 变了什么”。实现放在 `lumendb/catalog/diff.py`
（纯函数，可单测），比较前把每个对象收敛成只含 DDL 语义的签名字符串——
`root_page` / `last_page` / `row_count_hint` / `column_stats` / `stats_rows`
这些会被 ANALYZE / TRUNCATE / REINDEX 原地改写的字段天然不参与，因此“页号变了”
不会被误报成 schema 变化。输出是扁平的
`object_kind / object_name / change / detail`（表、列、索引、CHECK、外键、视图，
按类别 + 名字稳定排序），`detail` 对 `changed` 给 `before -> after`。
两端版本都可以写 `HEAD`；超出可读窗口（水位以下或当前版本以上）明确报错而不是
悄悄回退到当前版。新增 `tests/unit/test_catalog_diff.py` 10 例：增删对象、列类型
变更、DROP TABLE、视图变更、非 DDL 改动不产生差异、同版本为空 + notice、窗口外
报错、水位以下报错、语法错误、排序稳定。

2026-12-07 修掉 CI #420/#421 的红：`test_durable_lsn_tracks_page_eviction` 把
时序当语义。断言写的是 `durable_lsn <= committed_lsn`，而 `committed_lsn` 取自
`db.txns.current`——自动提交语句执行完后 `current` 是 None，于是这条断言退化成
`durable_lsn <= 0`：没有发生刷页的机器上恒真（空转），只要缓冲池因内存压力驱逐
过页就必红。ubuntu runner 上 CREATE TABLE + 10 行 INSERT 就驱逐了页，
`durable_lsn=12426`，五个 job 里三个 ubuntu 全红（Windows 两个 job 恰好没驱逐，
所以绿）。改成只断言语义：durable_lsn 永不超过 `wal.last_lsn`，checkpoint 之后
必然覆盖最后一个提交（提交 LSN 从提交账本取，不再依赖 `current`）。同时补
`test_durable_lsn_advances_on_page_eviction_without_checkpoint`：池子压到 8 页
写 200 行逼出驱逐，不做任何 checkpoint 也要求 durable_lsn > 0——这才是
`flush_page → wal.flush_upto` 那条路径的直接证据。

2026-12-07 迁移脚本生成（`SHOW CATALOG DIFF ... AS MIGRATION`）：把两版差异直接
渲染成可执行 DDL。实现放在 `lumendb/catalog/migration.py`，取向是「宁可少做、
不可做错」——只生成解析器确实支持的语句形态，主键属性变化、需要 USING 的类型
转换、带列级动作的外键一律输出 `-- 需要人工处理` 注释，类型转换额外给
`-- 需要人工确认` 提示，绝不猜语法。顺序按依赖排：删视图 → 删约束/索引 → 删列 →
加列 → 改列 → 加约束/索引 → 删表（子表先删）→ 建表（父表先建）→ 重建视图。
CHECK 与视图定义在 catalog 里存的是 token，渲染时字符串字面量补回引号并转义。
验证方式是**重放等价性**：`tests/unit/test_catalog_migration.py` 里有一条把
脚本逐条重放到旧版 schema 的库上，再断言新旧 catalog 的 `diff_catalogs` 为空；
另有「每条语句都能被 `parse_sql` 接受」「删表先删子表 / 建表先建父表」「主键变更
标人工处理」「同版本为空」「AS 之后只接受 MIGRATION」「字符串字面量渲染」。
2026-12-07 补（审查）：上面那段"顺序按依赖排"当时只写了**表内**顺序，没有
**跨表**依赖顺序，实测两个常见场景跑不通——「存量表加外键、被引用表是目标版新建
的」会在表还不存在时加约束；「删唯一约束、别表有外键依赖它」会因为依赖者还没删
而被拒。已重构成七段（删外键提到最前、加约束放到建表之后），并补了两条在未修复
时会变红的用例。另外补了两类**静默丢数据**的提示：列/表改名在 schema 层面等于
"删 + 加"，脚本会执行成功而数据没了，现在会输出 `-- 需要人工确认` 并给出 RENAME
写法。**脚本只搬 schema、不搬数据**，这一点也写进了 `docs/sql-support.md`。

过程中修掉自己一个方向写反的排序 bug（删表顺序要看「别人是否引用我」，
而不是「我引用了谁」）。

2026-12-07 运维面入口 `lumendb diff`：把 SQL 层的目录差异/迁移脚本搬到命令行，
不连 SQL 也能用。默认比较「上一版 → 当前版」（也就是最近一次 schema 变更），
`--from` / `--to` 可写版本号或 `HEAD`（显式 `HEAD` 不会被当成“没给”），
`--migration` 输出可直接重放的脚本（注释行以 `--` 开头，语句以 `;` 结尾），
`--json` 给机器读，`--fail-on-diff` 在有差异时返回 1 以便放进 CI 做 schema
漂移检查；目录还没有任何版本时直接说明并返回 0，版本越界/打不开返回 2。
新增 `tests/unit/test_cli_diff.py` 8 例。

2026-12-08 修正副本掉电模型的假红：`ReplicaPowerCut` 只记录**安装模型之后**打开的
fd，而副本的数据文件句柄在 `Replica.bootstrap` 时就开了，`disk.sync()` 的 fsync
因此落在空路径上——模型把"已经 fsync 过的页"当成丢失，`test_power_cut_at_every_fsync_converges`
从合并进来就一直红。现在 fsync 拿不到路径时按 inode 认领 `lumendb.data` /
`replica.lsn` / `commit-ledger.bin`，`tests/crash` 58 例全绿；引擎侧的
"页先落盘、marker 后推进"顺序不变量本来就成立。

2026-12-08 时态 SQL 补两个入口：`FOR SYSTEM_TIME AS OF '<时间>'`（SQL:2011 写法，
与 `AS OF SYSTEM TIME` 等价，解析器按后置别名规则避开 `FOR` 被当表别名的坑）；
`VACUUM [table] RETAIN TIME '<时间>'` 用提交账本把时间解析成 LSN，再走已有的
保 RID 在线回收——"保留最近 24 小时可回溯"不必自己算 LSN。两者与 `FULL` 互斥、
窗口外明确报错。全部 2991 例通过。

2026-12-08 时间回溯的三处收口：提交时刻改成**严格递增**（墙钟回拨时记
`max(now, 上一条+1µs)`），LSN 序与时间序因此同序，按时间查用 `bisect_right`
二分（10 万条账本不再线性扫）；账本里若夹着没有 `commit_time` 的提交（v1 条目、
副本应用主库 WAL）且正好落在“目标时刻与答案之间”，明确报错而不是跳过——跳过
会把洞后的提交当成没发生，读出偏旧但看起来正常的结果。`SHOW HISTORY WINDOW`
增加 `earliest_commit_time / latest_commit_time` 两列，直接给出可回溯的时间窗口。
新增 3 例（时钟回拨单调、未知时间夹层、窗口时间列）。

2026-12-08 `AS OF SYSTEM TIME '<时间>'`：提交账本升到 v2，每条记录多一个微秒级
`commit_time`（UTC）。时间字面量在**绑定阶段**解析成 LSN，语义是"目标时刻及以前
最后一次提交"；不带时区按 UTC 解释；早于账本最老提交报错并给出最早的 LSN/时间，
晚于最新提交取最新。`SHOW COMMIT LOG` 增加 `commit_time` 列（v1 条目显示
`unknown`，升级无需迁移）。多表 JOIN 共用一次解析，避免拼出"半新半旧"的行。
实现见 `Database.commit_lsn_at_time` / `commit_timeline`、`Binder._resolve_as_of`；
新增 `tests/unit/test_as_of_time.py` 9 例。

2026-12-08 掉电后的目录一致性：修掉两个"目录还在、页没了"的窗口——旧目录根页在
新链与 page 0 落盘前就被放进空闲表（打开库报「页 N 不是目录页（类型 0）」），
以及目录已经指向表根/索引根、那几页却还停在缓冲池里（checkpoint 一截 WAL 就
再也补不回来）。现在：释放页前先钉目录链与 page 0；事务提交返回后刷
`txn.structure_pages`（表根/链尾/索引根）；页写改成写完即 flush。另外新增恢复期
**目录根回退**（`lumendb/catalog/recoverable.py`）：最新一版引用了页型不对的
根页时，沿 `previous_root` 找到第一版"根页都能用"的目录并把 page 0 指过去，
日志里明说回退了几版。新增 `tests/unit/test_catalog_recoverable.py` 9 例；
`test_power_cut_ddl` 在 Linux 上从稳定红转绿。

2026-12-08 副本同步主库的提交时刻：`AS OF '<时间>'` 之前只在主库成立——副本应用
主库 WAL 时只登记 `xid -> LSN`，时间一律记 0，于是副本一旦按时间回溯就会撞上
"未知时刻夹层"而报错，重启后账本更是整段 unknown。现在 8 字节微秒时间戳直接
写进 `COMMIT` 记录的 payload（旧记录没有 payload，按未知处理，不需要迁移）；
副本 `_apply_records` 解析后 `install_commit_times`，本地账本改用
`commit_log_with_time()` 原子重写，重启后仍在。主库写、副本读，两边的“同一时刻”
因此指向同一个提交点——不是各记一份、靠时钟碰巧接近。副本换主后新主从账本里
最大时刻继续严格递增。新增 `tests/unit/test_as_of_replica.py` 3 例（主副本同点、
启动面板相等、重启保持），并让 `EXPLAIN` 把时间回溯解析出的 LSN 一起显示
（`[AS OF '<时刻>' -> LSN n]`），加 1 例。全量 2995 例通过。

2026-12-08 自动历史保留 `--retain-history`：到这一步，时间回溯的能力都在，但
“最近 24 小时可回溯”只是口号——VACUUM 每次都把下界推到最新，窗口内的旧版本
照样被回收。现在 `Database(history_retention_us=...)` / CLI `--retain-history 24h`
让 VACUUM 把下界停在“现在 - 保留时长”的提交点。判据必须是**区间**：只保护
“截止点那一刻可见”的版本会漏掉“截止点之后插入、之后又删除”的行，它们在
`[截止点, 现在]` 的中间目标点仍然要被读到，所以 `vacuum_online` 新增
`keep_versions_after_lsn`，把“截止点之后创建”的版本一并保留。截止点早于账本
最老提交（刚建的库配 30 天）→ 下界不动；晚于最近提交（保留 1 秒）→ 照旧推进；
`VACUUM FULL` 显式 opt-out 并重置窗口。新增 `tests/unit/test_history_retention.py`
5 例（窗口内三点可读、关闭策略时旧点拒绝、超长保留、FULL 不被挡住、CLI 时长解析），
全量 3000 例通过。

2026-12-08 保留策略补 SQL 入口：`VACUUM t RETAIN INTERVAL '1 hour'`。上一版的
自动保留只能靠打开库时配置，改一次策略要重启；现在按语句也能指定，且与库级
策略共用同一套区间判据（`keep_versions_after_lsn`）和时长解析
（`lumendb/sql/duration.py`，CLI `--retain-history` 也换成它，两处不会再各写一套
单位表）。时长支持 `90s` / `30 minutes` / `24h` / `7 days` / `2w`，裸数字按秒；
`INTERVAL` 与 `FULL` 互斥，未知单位、复合写法在解析期就报错。新增 3 例
（窗口三点可读、单位与垃圾输入、与 FULL 互斥），全量 3003 例通过。

2026-12-08 提交账本加时间范围查询：`SHOW COMMIT LOG BETWEEN '<t1>' AND '<t2>'`。
上一次只能全量列账本，想审计“这段时间谁提交过”得自己按时间串筛；现在绑定阶段
把两端时间解析成 LSN，按 LSN 区间裁（两端都含），`LIMIT n` 仍是取窗口内**最近**
n 条（与旧行为一致，不是最老 n 条），起点晚于终点直接报错。新增 3 例（区间与
LIMIT、反向边界、语法错误），全量 3006 例通过。

2026-12-10 条件 undo 不再被整页镜像糊弄：`recovery.py` 的
`_page_region_matches_new` 比较 after image 时，双方都先剔掉 pageLSN（页内
偏移 24..32）——此前 after image 带的 pageLSN 与 undo 现场永远不同，只要页是
VACUUM/压实产生的整页镜像，这条 undo 就被永久跳过。修后 seed 5 的 68 个断电点
全绿，`KNOWN_BAD_SEEDS` 从 `{4, 5}` 收窄到 `{4}`；
`tests/crash/test_recovery_undo_skip.py` 的“跳过必须留证据”用例改为钉住当时
仍可复现的 seed 4/cut=total 现场。

2026-12-10 自动 ANALYZE（autostat）：`TableDef.rows_modified_since_analyze`
内存账 + `Executor._autostats_touch`，改动行数跨过 `max(50, 10% × stats_rows)`
就在写路径末尾自动重采样（显式事务结束前不触发、没分析过的表不触发、显式
`ANALYZE` 与自动触发共用清零）。INSERT/UPDATE/DELETE 三处接入，
`tests/unit/test_autostats.py` 4 例钉住；`ci.yml` 同时新增
`deterministic-replay` job（200 seeds × 5 场景）。踩坑记录：这个内存账最初
顺手进了 `TableDef.to_json`，目录版本体积随之膨胀、`VACUUM CATALOG TO` 的页
预算当场被撑破——派生/易变账不该进持久化格式，已只留内存字段。

2026-12-10 掉电模型的 fsync 必须失败（修 seed 4 丢行）：`PowerCutController`
在进程“死后”原先静默 `return`，abort/清理路径于是继续“成功”刷 WAL，把
pageLSN 指向已丢失日志的数据页写进数据文件；恢复看到 pageLSN 比整个 WAL
还大就跳过 redo，再按 loser 二次 undo，恰好命中 page 3 槽目录 after image
的字节巧合，把已提交的父行截成 1 槽、外键悬空（seed 4 / cut=68）。模型改为
断电后 fsync 一律抛 `PowerCut`（真实掉电不会给进程第二次机会），`detach()`
同时卸载 controller（验证阶段重开库的是新进程，fsync 必须恢复正常）。seed 4
全部 68 个断电点（含撕裂）转绿，`KNOWN_BAD_SEEDS` 清空，全量 3016 例通过
（347.86s）。

2026-12-11 并发模式的 VACUUM 必须记物理原像（修掉电模糊 seed 7 索引整片丢
失）：并发写模式下 `bufferpool._undo_is_logical` 把堆页/B+ 树页判为逻辑撤销
（WAL 只记 `no_undo` 哨兵），`Executor.run` 只在 `_SCHEMA_CHANGING_STATEMENTS`
（不含 `Vacuum`）执行期临时关掉它。于是自动提交的 `VACUUM p` 压实堆页、重建
索引时一行物理原像都没记；断电后 loser 撤不回来，恢复出来的表行在、索引项
全缺——`tests/stress/test_power_cut_fuzz.py` 的 seed 7 cut=38 报 25 处
`index.entry_missing`（`p_pkey` 与 `idx_p_v_1` 都查不到 (2,'v2')…(1,'u1_73')）。
修法：`run` 里把判据从"schema 语句"扩成 `_structural_undo = _schema_statement
or isinstance(stmt, (Vacuum, VacuumCatalog))`，VACUUM 执行期同样强制记物理
原像（它本来就该可撤销：自动提交没有外层 ROLLBACK，崩溃恢复是唯一退路）。
同轮修掉两处测试自身的漏洞：`_run_workload` 调 `_pick_work` 漏传
`in_transaction`，BEGIN 内仍会挑 VACUUM，并发模式直接撞上"事务内 VACUUM
被拒绝"（8 个 fuzz 种子全红，基线 bf2a912 同样红——不是新回归）；条件 undo
的两个定向用例在并发模式没有被测对象（loser DML 无物理 undo 段），按模式
skip 而不是假装通过。新增 `tests/crash/test_power_cut_model.py` 3 例直接钉
"断电后 fsync 必须失败"（正常/ cut 点/ 断电后连续两次），把原来藏在 seed 4
用例里的模型契约搬到它该在的位置。现在串行 3038 passed、并发 3033 passed
+ 5 skipped，`KNOWN_BAD_SEEDS` 仍为空。

2026-12-12 autovacuum 后台 worker：不再只在提交路径上顺手收。此前
`_maybe_autovacuum` 只在 `commit_transaction` 尾部被调一次，写多停少的库
（批量灌完就没人再发语句）攒下的死行要等下一次提交才回收。现在
`--autovacuum-interval-ms n`（默认 0 = 保持旧行为，不起线程）会让
`Database` 起一个 daemon 线程 `lumendb-autovacuum`：`Condition.wait(naptime)`
睡够就扫一遍目录，把死行跨过阈值的表收掉；提交点判定"该收了"却因为条件
不满足只能记欠账时，顺手 `notify` 叫醒它，不必等满一个 naptime。提交路径与
后台线程之间用一把非阻塞的 `_autovacuum_gate` 互斥——两边同时判定时只有一边
真的跑，另一边直接返回，不排队。`close()` 里线程**先于** `flush_all` 和关句柄
停下（`join(timeout=10.0)`），否则 worker 一醒就要新开事务拿写者锁、而 close
正握着独占门等它，只能干等超时。只读副本与 `--no-autovacuum` 不起线程。
`tests/unit/test_autovacuum.py` 新增 6 例（默认不起线程、后台自行回收、
close 停线程、只读不起、负 naptime 报错、worker 忙时 close 仍能停），全量
3044 例通过（488.22s）。代价见 README 的 A/B：autovacuum 让批量插入慢约
4.9%（0.829 → 0.869 s / 2000 行），后台线程只在 naptime 到点时才碰目录。

2026-12-12 DP 候选顺序的代价展开到 `EXPLAIN`：此前只暴露状态数
`[candidates=N]`，看得见"搜了 15 个状态"，看不见落选顺序贵在哪。现在最外层
连接下面先一行 `选择 a, b, c`，再逐条列 `candidate 1/N* a, b, c: rows≈N cpu≈N
total≈N`（`*` 为胜出者，其余按 `rows + cpu` 升序，最多 5 条）。实现是重放 DP
最后一层：对每个末位源，取"全集合减去该源"的最优前缀，接上它再算一次
`join_estimate`——与 DP 内部比较的是同一个量，所以这是决策依据的展开，不是
事后复算。三个约束：候选只挂最外层连接（内层 Join 再带一份会重复打印）；
标签用逗号连接表名而非 `⋈`（EXPLAIN 文本会流到 cp936 控制台）；两表连接不走
DP，不能凭空冒候选。`tests/unit/test_optimizer_acceptance.py` 新增 2 例
（候选条数=源数、胜出者排第一且带 `*`、total 升序、整份 EXPLAIN 能
`encode("cp936")`；两表连接无候选），全量 3051 例通过（582.88s）。
`docs/portfolio.md` 里"下一步是把每个候选顺序的代价展开"的说法同步改成已完成。

2026-12-12 分歧尾巴截断：此前 follower 判出历史分叉后只有"整库重建"一条
路——哪怕只差最后几页，也要重拉整份基准备份、把旧文件改名留证。现在
`append_entries` 的请求带 leader 的任期分段、拒绝响应带 follower 的分段表
和 `common_ancestor`，follower 据此只回退分叉那一截：`pages_dirty_since(祖先)`
列出本地在祖先之后写过的页（这些页的 pageLSN 在 leader 侧可能低于祖先，
按"变化的页"永远筛不出来），`snapshot_pages` 按**并集**语义导出（变化页 ∪
点名页），`DiskManager.truncate_to_pages` 按 leader 的总页数截短文件（分叉
历史可能分配过 leader 从未有过的页，覆盖内容截不掉），最后进度退到新基线、
重放一段重叠 WAL。三个约束：截断模式下允许新基线早于共同祖先（页可以领先
于 checkpoint，进度就是要往回退，物理重放幂等）；leader 没报总页数（旧服务端）
时宁可不截；拿不到共同祖先就退回整库重建，全量重建仍是最后兜底。回调契约
兼容两种签名（四参数收祖先、三参数照旧），旧回调不会被 TypeError 打断自愈。
`tests/unit/test_quorum.py` 新增 5 例（祖先落在最后一个一致字节而非分段起点、
祖先被 match_lsn 夹住、分歧响应带回祖先与分段表、回调两种契约、端到端截断
后分叉数据真的消失），全量 3056 例通过（582.94s）。

2026-12-12 增量重建后副本拿到的是自己的旧元数据（真 bug）：`rebase_from_server`
用一个短命的 `DiskManager` 往暂存文件里逐页写 leader 的页，而它在 `close()`
时会 `_persist_meta`——把**打开暂存文件时**读到的旧元数据写回 page 0，正好
盖掉刚写进来的 leader 元数据。副本于是带着 leader 早已用掉的 `next_page_id`
和一份过期空闲表：只读时看不出来，一旦提升成主库，分配器就会把 leader 正在
用的页当空闲页发出去。修法是给 `DiskManager` 加 `reload_meta()`（重读
page 0、`validate`、重建空闲表与溢出链），在写完所有页之后、`truncate_to_leader`
之前调用。回归用例 `test_incremental_rebase_takes_the_leaders_meta_page` 断言
`next_page_id` / `num_pages` 与 leader 一致；去掉修法即失败（已实测）。
全量 3058 例通过（589.95s）。

顺带记一个账本工具坑：`add --kind measurement` 默认不带 tags，而 `drift` 只
采信 tags 含 `tests`/`ci` 的记录。跑完测试记新基线时忘了 `--tags tests`，
drift 会退回上一条旧基线，把**改对了的**文档判成漂移。回归用例
`test_drift_ignores_a_test_run_record_without_the_tests_tag` 钉住这条语义。

2026-12-21 补上 bitemporal 的有效时间轴：`FOR VALID_TIME AS OF '<时间>'`。此前
只有事务时间 `AS OF SYSTEM TIME`（走版本链读历史提交），现实里"这条业务事实在
某个业务时刻是否成立"没有对应能力。做法刻意选了风险最低的一条：记录头 38 字节、
页格式、WAL、崩溃恢复、索引识别器全部不动，有效时间做成普通行过滤谓词
（约定 `valid_from`/`valid_to` 两个 BIGINT 列存 epoch 微秒，区间左闭右开
`valid_from <= t AND valid_to > t`），复用现有 `Filter` 节点与 `compile()` 求值。
关键取舍：索引识别仍只看用户原始 where，有效时间由外层 Filter 复核——索引节点
继续只承诺"不漏行的超集"，与之前 lookup 家族补残余 Filter 的修复同一口径。
parser 把 SYSTEM TIME / VALID_TIME 两个子句收进同一次循环解析，顺序任意、可叠加
成双轴查询；时间解析抽到 `lumendb/sql/timeutil.py`，两种时间轴共用一套 UTC 规则。
`_contains_as_of` 只认事务时间的 LSN，所以有效时间作为普通谓词在 `INSERT ... SELECT`
和显式事务里照常生效（不是历史读，不受只读/单 LSN 限制），已加用例钉住。新增
`tests/unit/test_valid_time.py` 12 例（半开区间边界、WHERE/别名/JOIN 叠加、双轴、
时间格式、错误路径、重启、写语句与事务）。全量 4079 例通过（并行 8 进程 126.04s）。

2026-12-21 补上 SQL 标准的 `WINDOW` 命名子句：`SELECT ... FROM t WINDOW w AS
(PARTITION BY g) [,...]` 配合 `OVER w` / `OVER (w ORDER BY ...)` 引用。此前
`OVER` 后跟名字直接报"WINDOW 子句尚未实现"，用户只能把窗口定义在每处重复写一遍，
长查询里同一份分区/排序定义散落多份，改一处就要改全部。做法：AST 加 `WindowSpec.ref`
与 `NamedWindow`，parser 把命名定义收进 `Select.windows`、把 `OVER w` 解析成只带
`ref` 的空壳，绑定阶段再展开——这样 `OVER w` 与其等价的内联定义 render 出相同文本、
落到同一趟窗口计算，结果必然一致（差分用例即以此为准绳）。

关键取舍：命名窗口表是 **SELECT 局部**的。`bind_select` 进入时保存外层表、挂上本层
解析好的定义，退出时恢复，内层子查询/CTE/视图的同名窗口不会污染外层；展开时用引用
栈检测环，`w AS (w)` 和 `w1 AS (w2), w2 AS (w1)` 都报"命名窗口循环引用"而不是
无限递归。`OVER (w ...)` 的语义按标准的覆盖式继承：本层写了 `PARTITION BY` 或
`ORDER BY` 就整体覆盖对应子句，没写才继承基础窗口。新增
`tests/unit/test_named_window.py` 12 例（命名 vs 内联差分、继承、覆盖、链式继承、
多窗口并存、聚合窗口、同趟合并、未定义/循环/间接循环/重复定义四种错误路径、
子查询作用域隔离）。

2026-12-23 对齐时态数据库文献，补上有效时间窗口读与 sequenced 连接对齐：
`FOR VALID_TIME FROM '<起点>' TO '<终点>'`（左闭右开），并把此前只覆盖单表
过滤的有效时间轴扩展到多表。文献锚点：Dignös / Böhlen / Gamper「Temporal
alignment」(SIGMOD 2012) 的 snapshot reducibility 与 timestamp propagation、
Hu et al.「Computing Complex Temporal Join Queries Efficiently」(SIGMOD 2022)
的多表有效区间相交，以及 SQL:2011 的 PERIOD 区间语义。此前 `FOR VALID_TIME
AS OF` 只能把每张表各自裁到同一时刻，连接时会把"各自在窗口内有效、彼此
从未同时有效"的行配成一对（例如 `a[1,2)` 与 `b[4,5)` 同落在 `[0,10)` 窗内）。
做法：窗口条件紧贴数据源生成 `Filter`（修复有效时间谓词写在 WHERE 时把
`LEFT JOIN` 未匹配行滤掉的隐患），并在两侧都带有效时间子句时由绑定阶段
补 pairwise 重叠谓词——显式 JOIN 进 `ON`、逗号连接进 `WHERE`，用一维区间
的 Helly 性质保证整条连接链的有效区间公共交非空。新增
`tests/unit/test_sequenced_valid_time.py`，其中含常量扰动差分用例，以朴素
三向交参照逐行比对随机数据与随机窗口。

2026-12-23 继续按 SQL:2011 的 SELECT 侧时态读法补齐语法面：`FOR VALID_TIME
BETWEEN '<起点>' AND '<终点>'`（闭区间窗口，`valid_from <= 终点 AND valid_to > 起点`）
与 `FOR ALL VALID_TIME`（无有效时间过滤），并限制每个数据源最多一个有效时间子句；
不同数据源仍可各用不同读法。参照 Stratum 的 `doc/temporal-design.md`（其 SELECT 侧
覆盖 `AS OF` / `BETWEEN` / `FROM ... TO` / `ALL`，但因 rewriter 发出无限定列名而
拒绝同一查询出现两个 `FOR VALID_TIME`）；LumenDB 的限定名 per-table 子句组合能力
更强。新增 `tests/unit/test_sequenced_valid_time.py` 中闭区间边界、退化点窗、
`FOR ALL` 全历史、重复子句与 BETWEEN 错误路径用例。

2026-12-23 按 Stratum `src/stratum/sql.clj` 的 `translate-predicate` 与
`doc/temporal-design.md`「Allen interval predicates」补齐 10 个 4-arg 区间谓词
（`OVERLAPS` / `EQUALS_PERIOD` / `CONTAINS_PERIOD` / `PRECEDES` /
`STRICTLY_PRECEDES` / `IMMEDIATELY_PRECEDES` / `SUCCEEDS` /
`STRICTLY_SUCCEEDS` / `IMMEDIATELY_SUCCEEDS` / `MEETS`），取
`(a_from, a_to, b_from, b_to)` 表示半开区间，任一参数 `NULL` 按三值逻辑返回
`NULL`。实现落在 `_SCALAR_FUNCTIONS`，不新增 AST 节点或执行器路径；新增
`tests/unit/test_allen_intervals.py`（边界真值表、WHERE 过滤、NULL 传播、
与 `valid_from`/`valid_to` 联用、参数数量/类型错误路径、120 组随机区间 ×
10 谓词的朴素参照差分）。

2026-12-23 按 Stratum `src/stratum/sql.clj` 的 `agg-functions` 与
`doc/sql-interface.md`「Statistical Aggregates」补齐 9 个统计聚合：
`STDDEV` / `STDDEV_SAMP` / `STDDEV_POP` / `VARIANCE` / `VAR_SAMP` /
`VAR_POP`（Welford 在线方差，样本 n−1 / 总体 n）、`MEDIAN`、
`PERCENTILE_CONT(p, x)`（R-7 线性插值）、`PERCENTILE_DISC(p, x)`（离散分位）。
`AggSpec` 增加可选 `extra` 承载分位参数表达式，复用现有 `_Accumulator` 与
`GROUP BY` / `HAVING` / 标量聚合路径；新增 `tests/unit/test_stat_aggregates.py`
（精确数值、NULL/空组/单行、GROUP BY + HAVING + DISTINCT、错误路径、
3 组随机数据 × 10 指标的朴素参照差分）。

2026-12-23 按 Stratum `src/stratum/sql.clj` 的 `translate-function` 与
`doc/sql-interface.md`「Supported SQL Subset」补齐 19 个标量函数：数学
`SQRT` / `LOG` / `LOG10` / `EXP` / `FLOOR` / `CEIL` / `CEILING` / `SIGN` /
`ROUND` / `MOD` / `POWER`，字符串 `SUBSTR` / `SUBSTRING` / `REPLACE` /
`TRIM` / `CONCAT`，NULL 处理 `NULLIF` / `GREATEST` / `LEAST`。全部落在
`_SCALAR_FUNCTIONS`，不触碰 AST 与执行器；新增
`tests/unit/test_scalar_functions.py`（正常值、NULL 传播、19 条参数错误
路径、40 组随机数据的朴素参照差分）。

同日再补 `ILIKE` / `NOT ILIKE`：词法/语法/AST 增加 `case_insensitive` 标志，
Binder 对模式正则加 `re.IGNORECASE`，且显式禁止 `ILIKE` 走大小写敏感的
`LIKE` 前缀范围索引；新增 `tests/unit/test_ilike.py`。

同日把随机查询差分 fuzz 固化为常设门禁：`tests/unit/test_query_fuzz_oracle.py`
用固定种子生成 600 组 WHERE（三值逻辑、OR/IN/LIKE/BETWEEN、NULL）×
ORDER BY / DISTINCT / GROUP BY / LIMIT 查询，对照 Python 参照模型逐项
比对内容与排序键；加入 `scripts/gates.py` 的 `ORACLE_TESTS`，所有档位
必跑，约 1 秒。

同日再按 Stratum 的 `DATE_TRUNC` / `EXTRACT` / `DATE_ADD` / `DATE_DIFF`
补齐日期/时间标量函数（`lumendb/plan/datefuncs.py`）：以 UTC 微秒整数
表示时间点，接受 ISO-8601 字符串输入，支持固定与日历单位、周一为周起点、
月末夹日与 `EXTRACT(field FROM ts)` / `EXTRACT(field, ts)` 两种语法；
`parser.py` 增补 EXTRACT 专用语法，新增 `tests/unit/test_date_functions.py`。

同日再补 Stratum Supported SQL Subset 中的 `FROM read_csv('file.csv')` 表函数：
`lumendb/plan/csvsource.py` 按表头推断 INT/FLOAT/TEXT 并把空单元格映射为
NULL；`TableRef` 增加 `csv_path`，绑定阶段生成 `Values` 节点，因此 WHERE /
GROUP BY / JOIN / 别名等全部复用既有路径；新增 `tests/unit/test_read_csv.py`。

## 明确不做

- `MATCH PARTIAL` 外键匹配：PostgreSQL 本身不支持，不实现。
- 递归 CTE 的 DML 形态：当前只支持递归查询。
- 分布式事务：不在本项目范围内。

## 阶段纪律

- 每个阶段先写“输入/输出/完成标准/回退”，再动代码。
- 新能力必须同时补：正向测试、错误路径测试、文档、测试数更新。
- 推送后核对 CI；CI 未绿不进入下一阶段。
- 不为追求提交数量跳过前置层；若前置层缺失，先补基础设施。
