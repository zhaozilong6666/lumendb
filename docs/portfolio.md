# 怎么把这个项目写进简历、怎么在面试里讲

这个文件不是给"读者"看的，是给你自己用的：面试前十分钟翻一遍，确保每个
数字和每个技术点都能落到具体代码上。

## 一句话定位

> 用纯 Python（零第三方依赖）从零实现了一个单机关系型数据库引擎：4096B
> slotted page 存储、B+ 树索引、WAL + ARIES 风格崩溃恢复、MVCC 快照隔离、
> 手写 SQL 词法/语法/绑定/执行器，并实现了 PostgreSQL v3 wire protocol，
> 可以直接用 `psql` 连上去查询。

这句话里每个名词都对应仓库里一段可运行的代码和一个能跑的测试，不是概念堆砌。

## 简历写法（中文）

> **LumenDB — 从零实现的关系型数据库引擎**（个人项目，Python 3.12，零第三方依赖）
>
> - 实现 4096B slotted page 存储格式与 38B 堆记录头，支持行内变长编码、
>   RID 稳定寻址、MVCC 版本链与惰性删除；
> - 实现 B+ 树索引（分裂、范围扫描、空节点塌陷），随机插入/删除与内存
>   `dict` 对照校验，并用全树不变量检查兜底；
> - 实现 WAL 与 ARIES 风格 redo/undo 恢复，以 pageLSN 保证重放幂等；
>   新 WAL 记录带 CRC32（rtype 高位标记、兼容无 CRC 旧记录），完整记录校验
>   失败会拒绝恢复而不会被当成崩溃残尾静默截断；
>   用"绕过缓冲池直接写数据页"的方式模拟断电，验证已提交数据存活、
>   未提交数据回滚；
> - 显式 `ROLLBACK` 不只写 abort 日志：Buffer Pool 按事务记录页的 before image，
>   逆序恢复并写 CLR 推进 pageLSN；同时恢复 Catalog 的表/索引根页与目录根指针，
>   使 `TRUNCATE`、`VACUUM`、DDL 在事务中真正可回滚（含重启回归测试）；
> - 实现事务内 `SAVEPOINT` / `ROLLBACK TO SAVEPOINT` / `RELEASE`：保存点记录
>   页 undo 与目录 undo 的深度，回滚只撤销保存点之后的部分，失败语句可用保存点
>   恢复后继续事务；
> - 手写 SQL 词法分析器与递归下降解析器，把表达式编译成闭包以消除执行期的
>   名字解析开销；等值和范围条件命中索引时生成索引计划，
>   等值连接生成哈希连接（NULL 键不匹配、重复键展开、剩余谓词复核），
>   支持 `UNION` / `UNION ALL` 集合算子与整体排序/限量，非递归 `WITH`（CTE）
>   按书写顺序绑定并可在 `FROM` 中当作表引用，也支持 `WITH ... INSERT ... SELECT`，
>   `WITH RECURSIVE` 用 seed + 递归项逐轮迭代（`UNION ALL` 保留重复、`UNION` 去重），
>   `INSERT ... SELECT` 先物化来源再批量写入（避免自插入无限增长），
>   `CREATE TABLE AS SELECT` 从查询输出推断列名/类型并落表，
>   `INSERT` / `UPDATE` / `DELETE` 支持 `RETURNING`（新行/旧行语义、`*` 展开），
>   `INSERT ... ON CONFLICT DO UPDATE` 支持冲突目标匹配唯一索引并在旧行上
>   计算赋值、同步索引，
>   `EXCEPT` / `INTERSECT` 支持集合差与交集（`INTERSECT` 优先级更高），
>   `ALTER TABLE ADD COLUMN` 走目录升级 + 旧记录读时补齐（不重写堆页），
>   `ALTER TABLE RENAME TO` / `RENAME COLUMN` 只改目录并同步索引列引用；列级/表级
>   `CHECK` 约束以 token 切片持久化，写入统一校验并支持存量回填；`RENAME` 会同步
>   重写 token 里的列/表引用；`ALTER COLUMN
>   SET/DROP NOT NULL` 先校验存量行，再只改目录约束；`DROP CONSTRAINT` 可移除
>   CHECK、UNIQUE 或 PRIMARY KEY（删除主键保留 NOT NULL），`DROP INDEX`
>   拒绝约束索引；`ADD COLUMN ... CHECK` 会先按默认值补齐旧行再验证；`ALTER COLUMN
>   TYPE / SET DATA TYPE` 走全表物化、类型预校验、可选 `USING` 表达式，并把可见行
>   写入新的 shadow heap 后切换根页、重建全部索引；`DROP COLUMN` 同样走 shadow
>   heap，被索引/约束引用的列要求先删除依赖；`UPDATE ... FROM` 支持单源表连接更新，
>   `DELETE ... USING` 支持单源表连接删除；`RENAME CONSTRAINT` 可改 CHECK/UNIQUE/
>   主键约束名；列级 `REFERENCES` / 表级 `FOREIGN KEY` 支持复合键、自引用和默认
>   取主键，`MATCH SIMPLE/FULL` NULL 语义，支持 `ON DELETE/UPDATE CASCADE` 递归处理、
>   `SET NULL` 置空、`SET DEFAULT` 回填默认值、`NO ACTION` 与默认 `RESTRICT`，
>   `DEFERRABLE INITIALLY DEFERRED` 在提交前补检，并支持事务内
>   `SET CONSTRAINTS ... DEFERRED/IMMEDIATE`，写入/更新/删除统一校验并在目录中
>   持久化，同时保护
>   DROP COLUMN / ALTER TYPE / DROP TABLE / TRUNCATE 等依赖路径；
>   `CREATE VIEW` 保存 `AS` 之后的词法切片，不物化数据，查询时展开为 `CteScan`，
>   支持 `OR REPLACE`、显式列名和 `SHOW VIEWS`，建视图时即校验绑定，
>   并把真实表/视图依赖落进目录，`DROP TABLE` / `DROP VIEW` 会拒绝悬空删除；
>   `EXPLAIN` 输出真实执行路径，`EXPLAIN ANALYZE` 标注实际耗时与行数；
> - 实现 PostgreSQL v3 wire protocol（启动握手、simple/extended query、
>   Parse/Bind/Describe/Execute、`$n` 文本/二进制参数、Describe Statement/Portal
>   静态列描述、Close 生命周期、带 SQLSTATE 的错误响应），可直接用 `psql` 连接；
> - 实现物理复制与只读副本：新页首次修改写 `PAGE_IMAGE` 保证物理 WAL 自包含，
>   `WALServer` 通过 TCP 提供基准备份和增量 WAL 流，`Replica` 按 LSN 重放页更新
>   与事务状态、以 pageLSN 幂等、用 `replica.lsn` 断点续传，只读 `Database`
>   在语句入口拒绝写入，`lag_lsn` 量化延迟；基准备份用 `Database.snapshot`
>   冻结写路径、先 checkpoint 再读数据文件，手动提升用共享 `PromotionFence`
>   marker 阻止旧主继续写；`ReplicationMonitor` 在连续网络失败后自动提升；
>   `QuorumNode` 的多数派投票必须在拿到多数节点同意后才允许提升，投票状态
>   持久化任期并按 Raft 的 `(last_term, last_lsn)` 字典序拒绝落后或同 LSN
>   但任期更旧的候选，失败时副本保持只读；选举当选时用本轮投票返回的 `match_lsn`（真正持有，不是"听到过"的 `last_lsn`）建立"已验证 commit index"（只算本轮响应，不吃陈旧水位），新 leader 第一笔写不必等心跳即满足多数派屏障；`commit_lsn` 与 `verified_commit_lsn` 分开，避免"leader 口头告知"把水位虚抬到多数派未持有的位置，且 witness（只投票不带数据）的 `match_lsn` 恒为 0，听再多心跳也虚抬不了自证水位；`Lease` 用 TTL 约束旧主库
>   续租，超时未续租即自行停写，候选节点等旧租约过期后才获取新租约，租约操作用锁文件串行化并由后台 keeper 续租，`QuorumNode.heartbeat_round()` / `renew_lease()` 在多数派心跳确认后才续租，提升后的新主库把租约与当前任期组合成 `LeaseFence` 写围栏，自动故障切换也把租约与写围栏串到提升路径，独立 `HeartbeatLoop` 在后台持续发心跳并在任期变化时回调；`Database(fence_path=/lease_path=)` 打开时立即校验共享 marker 并持续接进写路径，堵住"旧主库崩溃重启后双写"的洞；另有 prefix-checked `append_entries`，能把带 CRC 的连续 WAL 条目按逐条任期推给已绑定 `Replica.apply` 的节点，拼接点任期分歧或 WAL 缺口自动触发基准备份重建（leader 侧还会主动下发 `rebuild_hint`），心跳超时自动触发竞选、双候选竞争收敛到唯一主库；分歧尾巴按共同祖先截断（只回拉祖先之后写过的页，拿不到祖先才退回整库重建），follower 侧 commit index 沿用标准 Raft 的 leader 口头告知 + `verified_commit_lsn` 多数派自证（不做 match 表广播）；
> - 处理降级/关闭与在途 SQL 的竞争：`close()` 先等待只读语句退出，再回滚线上未提交事务并关闭句柄；
>   pgwire 的写/COMMIT/SAVEPOINT 路径与 `Database._write_lock` 对齐，避免 step_down 之后仍有写落到已关闭的 WAL。
> - 把"每条 DML 都全量重写系统目录"改成"结构指纹变化才写"：目录持久化是整链重建 + 全页 before/after WAL，此前逐行 INSERT 会写 13 KB/行；现在按（表 root_page / last_page / 各索引 root_page）的整目录指纹判定，只在新页分配或索引重建时落盘，`row_count_hint` 降级为可丢的内存提示。逐行插入 WAL 从13,006 B/行降到 794 B/行（**1/16.4，−93.9%**），并补了"分配首页必须落盘""跨页插入后重开页链完整""单页内插入不重写目录"三条回归用例。
> - 让只读语句不再写 WAL：自动提交的 SELECT/EXPLAIN/SHOW 此前也写
>   BEGIN/COMMIT 记录，组提交的 leader 必然 fsync ——**每条 SELECT 都要落盘一次**。
>   只读事务改为不写记录、只登记快照起点（仍阻止 checkpoint 回收旧版本页），
>   pgwire 的读路径改走 `read_guard()` 不拿写者锁。同机 100 次
>   `SELECT COUNT(*)` 实测：WAL 4,200 B → **0 B**，单次延迟 1.45–1.52 ms →
>   **0.18 ms（1/8.3，−88%）**。
> - 服务端并发：语句执行移入线程池（`min(32, cpu+4)` 个工作线程），
>   每个 wire 会话一个独立执行器，只读语句走 `read_guard()` 不拿写者锁；
>   写语句仍由 `_write_lock` 完全串行（行/键锁未做前的刻意选择）。目录访问加
>   叶子 RLock（23 个方法），避免 CPython 的
>   "dictionary changed size during iteration"。两条连接各跑一条 sleep(0.12)
>   的 SELECT 总耗时 < 0.228 s（串行应 ≥ 0.24 s），慢查询期间新连接握手不被阻塞。
> - 把结构性写与在途只读语句互斥：读并发放开后，VACUUM 的"查 active_xids
>   → 重排页"之间存在窗口，新开的读事务照样能扫到正在重排的页（TRUNCATE 与
>   shadow heap 重写同理）。新增 `exclusive_guard()`（拿写锁后等读者归零并
>   挡住新读者，条件变量本来就绑在写者锁上，不引入 ABBA），
>   VACUUM/TRUNCATE/ALTER TYPE/DROP COLUMN 四类语句走它；顺带把 VACUUM 从
>   "遇并发读直接报错"变成"等读者退出（毫秒级）后独占执行"，
>   3 读线程 + 1 VACUUM 的 8 秒压测从"每次都抛错"变成 **0 异常**。
> - 把副本的原子应用单元从"每 512 条记录"改成"整个事务"：一条 DML 会拆成
>   表页 + 各索引页多条 WAL 记录，按记录数切组会让读者在组边界看到"表页已
>   应用、索引页未应用"——顺序扫描与索引扫描对不上，极端时抛出
>   `BTreeInvariantError`。服务端 `fetch` 回退到批内最后一个 COMMIT/ABORT
>   之后，副本按事务边界切组（窗口内没有边界就向后延伸到最近边界，绝不把
>   一个事务切成两半），**两侧一起对齐才有效**（只对齐一侧时组起点由上一组
>   决定、且一个事务可能跨两个批）。400 行 + 二级索引、
>   `_apply_chunk_size=1` 的对照实验：不一致从 **7 次**（样本全部
>   `(51, 50)`，索引落后表页，并伴随 `BTreeInvariantError`）降到 **0 次**；
>   顺带澄清统计口径——两次独立查询之间 `a < b` 属前缀合法前进，判据是
>   `a > b`。
> - 复制流的传输层硬化：二进制记录帧（`struct` 23 B 定长头替代 JSON+base64，
>   1000 行一轮 WAL 编码后 863 KB → **456 KB，1.89x / 省 47.2%**，老客户端
>   不受影响）、长连接复用（服务端按请求循环，同一连接可混用压缩与二进制
>   帧，10 s 空闲回收线程，握手约 0.1 ms 故收益只在跨网络）、请求行有界读取
>   （堵住"一条巨型行把处理线程内存打爆"）、`Replica.wait_until(lag)` 跟随
>   读等待与重建失败自愈、`Replica.snapshot_read()` 把多条只读语句固定在
>   同一个已应用前缀上（代价是上下文期间 apply 停摆，只用于短读）。> - 1335 个自动化测试（含崩溃注入），全量套件跑完 75-135 s，CI 覆盖
>   Ubuntu/Windows × Python 3.12/3.13。

## 简历写法（English）

> **LumenDB — a relational database engine built from scratch** (Python 3.12,
> standard library only)
>
> - Designed a 4096-byte slotted-page storage format with a 38-byte tuple header,
>   in-place variable-length encoding, stable RID addressing, MVCC version chains
>   and lazy deletion.
> - Implemented a B+ tree index (node splits, range scans, empty-node collapse),
>   cross-validated against an in-memory `dict` plus whole-tree invariant checks.
> - Built a WAL with ARIES-style redo/undo recovery; pageLSN makes replay
>   idempotent. New records carry a CRC32 (high bit of rtype, legacy frames
>   stay readable); a complete-record checksum failure aborts recovery instead
>   of being silently treated as a torn tail. Crash safety is verified by
>   bypassing the buffer pool and writing pages directly, then reopening and
>   asserting committed rows survive while uncommitted ones roll back.
> - Explicit ROLLBACK restores page before-images in reverse order and writes
>   CLRs to advance pageLSN; catalog table/index root pointers and catalog_root
>   are restored too, so TRUNCATE, VACUUM and DDL are rollback-safe across reopen.
> - Implemented transactional SAVEPOINT / ROLLBACK TO SAVEPOINT / RELEASE:
>   savepoints capture page-undo and catalog-undo depths, so a failed statement
>   can be rolled back while the transaction continues.
> - Wrote the SQL lexer and recursive-descent parser by hand, and compile
>   expressions into closures so name resolution is paid once at bind time.
>   Equality and range predicates on indexed columns become index scans;
>   equi-joins use a hash join (NULL keys never match, duplicate keys expand,
>   residual predicates are rechecked); `UNION` / `UNION ALL` are supported
>   with compound-level ORDER BY and LIMIT; non-recursive `WITH` (CTEs) are
>   bound in declaration order and can be referenced as tables in FROM;
>   `WITH ... INSERT ... SELECT` uses the same scope;
>   `INSERT ... SELECT` materializes its source before writing;
>   `CREATE TABLE AS SELECT` infers column names/types and creates a plain table;
>   `INSERT` / `UPDATE` / `DELETE` support `RETURNING` (new-row/old-row semantics
>   and `*` expansion);
>   `INSERT ... ON CONFLICT DO UPDATE` matches unique-index conflict targets,
>   evaluates assignments on the old row and maintains indexes;
>   `EXCEPT` / `INTERSECT` implement set difference and intersection;
>   `WITH RECURSIVE` iterates seed + recursive term round by round
>   (`UNION ALL` keeps duplicates, `UNION` deduplicates);
>   `ALTER TABLE ADD COLUMN` upgrades
>   the catalog and pads old records at read time instead of rewriting the heap;
>   `ALTER TABLE RENAME TO` / `RENAME COLUMN` update catalog metadata and
>   index column references without rewriting heap records; column- and table-level
>   `CHECK` constraints persist token slices, enforce on all writes and backfill
>   existing rows; `RENAME` rewrites table/column references inside the tokens;
>   `DROP CONSTRAINT` removes CHECK, UNIQUE or PRIMARY KEY constraints (dropping
>   a primary key keeps `NOT NULL`), while `DROP INDEX` rejects constraint-owned
>   indexes; `ADD COLUMN ... CHECK`
>   pads old rows with the default before validating; `ALTER COLUMN
>   SET/DROP NOT NULL` validates existing rows and updates only the catalog;
>   `ALTER COLUMN TYPE` / `SET DATA TYPE` materializes rows, pre-validates
>   conversions/defaults/CHECKs, applies an optional `USING` expression, then
>   writes visible rows into a shadow heap, swaps the root page and rebuilds
>   all indexes; `DROP COLUMN` uses the same shadow-heap rewrite and rejects
>   columns referenced by indexes/constraints until those dependencies are
>   dropped; `UPDATE ... FROM` joins one source table into the update target;
>   `DELETE ... USING` supports one source table for joined deletes;
>   `RENAME CONSTRAINT` renames CHECK/UNIQUE/primary-key constraints;
>   column-level `REFERENCES` and table-level `FOREIGN KEY` constraints support
>   composite keys, self-references and implicit primary-key targets, support
>   `MATCH SIMPLE/FULL` NULL semantics, `ON DELETE/UPDATE CASCADE`,
>   `SET NULL`, `SET DEFAULT`, `NO ACTION` and the default `RESTRICT` on writes,
>   updates and deletes, with `DEFERRABLE INITIALLY DEFERRED` commit-time checks
>   and transactional `SET CONSTRAINTS ... DEFERRED/IMMEDIATE`,
>   persist in the catalog, and guard `DROP COLUMN` / `ALTER TYPE` / `DROP TABLE`
>   / `TRUNCATE` dependency paths;
>   `CREATE VIEW` persists the token slice after `AS` instead of materializing
>   data, expands to a `CteScan` at bind time, and supports `OR REPLACE`,
>   explicit column names and `SHOW VIEWS` with bind-time validation; resolved
>   table/view dependencies are persisted so `DROP TABLE` / `DROP VIEW` reject
>   dangling deletions;
>   `EXPLAIN` reports the plan that actually runs, and `EXPLAIN ANALYZE`
>   annotates each operator with actual time, rows and loop count.
> - Implemented the PostgreSQL v3 wire protocol (startup handshake,
>   simple/extended query, Parse/Bind/Describe/Execute, `$n` text/binary
>   parameters, static Describe metadata, Close lifecycle, SQLSTATE-bearing
>   error responses), so `psql` can connect directly.
> - Built physical replication and read-only replicas: first-touch page images
>   make the WAL self-contained for newly allocated pages, a TCP WAL server
>   streams base backups and incremental records, the replica applies page
>   updates and transaction states in LSN order with pageLSN idempotence,
>   resumes from an atomic `replica.lsn` marker, rejects writes at statement
>   entry, quantifies lag with `lag_lsn`; base backup freezes the write path
>   with `Database.snapshot`, and manual promotion uses a shared
>   `PromotionFence` marker to stop the old primary from writing;
>   `ReplicationMonitor` promotes after consecutive network failures; a
>   `QuorumNode` campaign needs a majority of persisted votes before promotion,
>   and votes are ordered by Raft's `(last_term, last_lsn)` tuple so a candidate
>   with the same LSN but an older last term is rejected; a failed campaign
>   leaves the replica read-only; a file-backed `Lease`
>   with a TTL makes the old primary self-fence once it stops renewing, while a
>   candidate waits for the old lease to expire before acquiring it. A
>   `QuorumNode.heartbeat_round()` / `renew_lease()` path renews only after a
>   majority of heartbeat acknowledgements. `Database(fence_path=, lease_path=)`
>   re-checks the shared markers at open time and on every write, so a
>   crashed-and-restarted old primary cannot silently resume as a second
>   writer. A prefix-checked `append_entries` pushes contiguous CRC-protected
>   records with per-entry terms into a bound `Replica.apply`; splice-point term
>   divergence or a WAL gap triggers an automatic base-backup rebuild (the
>   leader also proactively sends a `rebuild_hint`), heartbeat timeout drives
>   automatic election and competing candidates converge on a single leader;
>   the election winner seeds a verified commit index from the `match_lsn`
>   values returned by its own vote round (held progress, not heard
>   `last_lsn`; stale watermarks are ignored), so its first write
>   satisfies the quorum barrier without waiting for a heartbeat;
>   `commit_lsn` (leader-announced) and `verified_commit_lsn` (recomputed from
>   majority `match_lsn`) are kept apart so an inflated watermark cannot
>   release the barrier early. Divergent-tail truncation is replaced by a full
>   rebuild, and the follower commit index follows standard Raft
>   (leader-announced `commit_lsn` + majority-derived `verified_commit_lsn`),
>   so no match-table broadcast is implemented.
>   Replication transport is also hardened: a binary record frame (23-byte fixed
>   header, `struct`, 863 KB → 456 KB for a 1000-row WAL round, 1.89x / 47.2%
>   smaller, backward compatible), connection reuse (one socket serves many
>   requests, mixing zlib and binary framing, with a 10 s idle timeout),
>   bounded request-line reads, `Replica.wait_until(lag)` follow-reads with
>   rebuild self-healing, and `Replica.snapshot_read()` pinning several
>   read-only statements to one applied prefix. Replication also has a
>   transaction-level apply unit: one DML is several WAL records (heap page +
>   one per index page), so record-count chunking exposed "heap applied,
>   index not yet" at group boundaries (sequential vs index scans disagreed,
>   occasionally `BTreeInvariantError`); the server now truncates each batch
>   after the last COMMIT/ABORT and the replica cuts groups only on
>   transaction boundaries (extending forward when the window has none), which
>   took a 400-row/two-level-index stress probe from 7 mismatches (all with
>   the index lagging the heap) to 0.
> - Close/step-down races are explicit: `close()` waits for active readers,
>   aborts live wire transactions, and pgwire write/COMMIT/savepoint paths use
>   the same write lock, so no statement can land on a closed WAL.
> - Cut system-catalog rewrites out of the DML hot path: catalog persistence
>   rebuilds the whole page chain with full-page before/after WAL images, so a
>   row-by-row INSERT previously logged 13 KB per row. The executor now
>   fingerprints the catalog structure (table `root_page`/`last_page`, per-index
>   `root_page`) and persists only when it changes, demoting `row_count_hint`
>   to a droppable in-memory estimate. Row-by-row INSERT WAL drops from
>   13,006 B/row to 794 B/row (**16.4x less, -93.9%**) with three regression
>   tests (first-page allocation must persist, page chain survives reopen,
>   single-page inserts do not rewrite the catalog).
> - Read-only statements no longer write WAL: auto-commit SELECT/EXPLAIN/SHOW
>   used to append BEGIN/COMMIT records, and the group-commit leader always
>   calls fsync, so every single SELECT paid a durable write. Read-only
>   transactions now skip the records and only register their snapshot start
>   (still blocking checkpoint from recycling versions they may read), and the
>   wire-protocol read path uses `read_guard()` without the writer lock.
>   Measured over 100 `SELECT COUNT(*)`: WAL 4,200 B -> **0 B**, per-statement
>   latency 1.45-1.52 ms -> **0.18 ms (8.3x faster, -88%)**.
> - Server-side concurrency: statement execution runs on a worker pool
>   (`min(32, cpu+4)` threads) with one executor per wire session; read-only
>   statements take `read_guard()` instead of the writer lock, while writes
>   stay fully serialized on `_write_lock` (deliberate until row/key locks
>   land). Catalog access is guarded by a leaf RLock (23 methods) so a DDL
>   thread cannot mutate a dict mid-iteration. Two connections each running
>   a sleep(0.12) SELECT finish in under 0.228 s (serial would be >= 0.24 s),
>   and a new connection's handshake is not blocked during a slow query.
> - 1335 automated tests including crash-injection and a 20-seed randomized
>   crash-consistency suite (full run 75 s); CI matrix covers
>   Ubuntu/Windows × Python 3.12/3.13.

## 七个可深挖的点（面试主力）

### 1. 为什么用物理日志（page-level redo）而不是逻辑日志

物理日志记录"某页某偏移的旧值/新值"，redo 时不需要重新推导执行计划，
只要把字节写回去，天然幂等——用 `pageLSN` 判断"这页是否已经重放过这条
日志"即可。代价是日志体积大（整页 4096B），但对这个规模的项目，正确性
远比日志压缩重要。逻辑日志（记录"插入了哪一行"）体积小，但 redo 时要
重放执行逻辑，一旦执行器有不确定行为（比如依赖当前时间）就会重放出不同
结果。

组提交已经落地：`TransactionManager` 用一个提交队列和单 leader，把同一刷盘
窗口内的多个 COMMIT 记录合并成一次 `fsync`；等待者只在自己的记录持久化后
才变成 `COMMITTED`。WAL 增长超过 `checkpoint_wal_bytes` 时还会自动
checkpoint（刷脏页 + 写 CHECKPOINT + 前移 `checkpoint_lsn`）。日志按
`wal-<first_lsn>.log` 分段，checkpoint 后只回收不再被活跃事务引用的旧段。
还可以继续做的是把整页日志改成"页内 delta"；按提交数触发的 checkpoint
已经作为 `checkpoint_every_commits` 落地。

### 2. 一个真实的 B+ 树坑：键里多塞了 RID

最初的实现里，调用方传 `values = 列值 + RID`，树内部又自己拼了一次 RID，
导致键长度是 5 而不是 3。索引能写进去，但删除时按 3 个值找不到，删除失效、
重插报重复键。教训是"复合键的边界必须只有一个地方负责拼装"。
现在 `KeyCodec` 负责在列类型后追加 RID，`insert/delete` 只接收列值。

### 3. UPDATE 的"自反馈"bug（最值得讲的一个）

`UPDATE t SET v = v + 1` 在数据跨页之后会**无限执行下去**：执行器一边
顺序扫描堆表，一边把新版本追加到堆里；扫描器走到下一页时又看到了刚写进去
的新版本，于是继续更新，循环不终止。

问题的本质是"边遍历边修改"违反了迭代器的不变量。修复方式是先把目标行
物化成列表再修改（`targets = list(heap.scan(txn))`），并把这条写成了回归
测试：插入 500 行（跨 6 页）后更新，断言行数仍是 500。

怎么发现的：基准脚本跑 `UPDATE 500 行` 时卡住两分钟不出结果，`cProfile`
显示 scan 调用次数远超行数——这个 bug 只在跨页时出现，小数据量的单测
永远测不到。

### 5. 一个"看起来支持、其实没接线"的 HAVING bug

最危险的一类 bug 不是崩溃，而是**功能静默失效**：解析器认识 `HAVING`，绑定器
会编译它，`docs/sql-support.md` 也写着支持——但执行计划里根本没有这个过滤节点，
`HAVING SUM(v) > 30` 会把所有分组原样返回。

它之所以长期没被发现，是因为原来的测试数据让每个分组都满足条件：
`(1,10),(1,20),(2,30)` 两组 `SUM(v)` 都是 30，`> 25` 恒真。测试通过，功能是假的。
修的时候把数据改成 `(2,30),(2,1)`，让一组满足、一组不满足，测试才真正有判别力。

现在 `HAVING` 被编译成 `Aggregate` 之上的 `Filter`；同时 `GROUP BY` 支持任意
表达式，SELECT 里的同形表达式会被改写成对分组键的引用。这件事的教训是：
**测试用例必须能让错误实现失败**，否则它只是给"已经写了代码"盖章。

### 6. 为什么系统目录存在数据文件里，而不是单独的 JSON 文件

如果目录是外部文件，它和数据页就无法"一起"崩溃或一起回滚：DDL 提交到
一半进程被杀，可能出现"目录里有这张表，但数据页没建"。把目录编码成 JSON
存进数据文件自己的页链（`PageType.CATALOG`），目录的更新就自动走同一套
WAL 与事务机制，原子性由已有的基础设施保证。

代价是每次 DDL 都要重写整条目录链（目录小，可接受），而且目录加载要
处理"页尾填充零字节"这类细节（踩过：直接 `json.loads` 会报 `Extra data`）。

### 7. 为什么选 PostgreSQL 协议而不是自己写个 HTTP 接口

因为"能直接用 `psql` 连上"是一个无法伪造的验收标准：握手字节、类型 OID、
`RowDescription` 的字段顺序、`ReadyForQuery` 的事务状态，任何一处不对，
客户端就会报协议错误。相比之下，自定义 HTTP 接口只有自己写的客户端能跑，
说服力弱得多。

讲的时候可以补一句：我知道自己没做 TLS（`SSLRequest` 回 `N`），但参数绑定是做了的——
`Parse` 记下客户端声明的类型 OID，`Bind` 把文本/二进制参数解码，`Describe` 回
`ParameterDescription`。JDBC 风格的"预处理语句 + 参数"能跑通，这条边界是我
主动划的，不是"忘了"。

多连接隔离还踩过一个坑：`Database._txn` 是单连接时代的字段，而 wire 服务端
所有连接共用一个 `Database`。结果 A 连接 `BEGIN` 之后，B 连接的查询会直接
加入 A 的事务，**读到未提交数据**。修法是把事务挂到 `Session` 上，`Database`
退回纯执行门面；连接断开时回滚未提交事务，失败事务的 `COMMIT` 按 PostgreSQL
语义变成 `ROLLBACK`。这条行为由两个真实 socket 连接的测试覆盖，而不是只测
单连接的 SQL 语义。

互操作也不是"自己测自己"：本机没有 psql，我用同源的 libpq 驱动 psycopg2
跑通了 `examples/psycopg2_smoke.py`——DDL、参数化查询、两连接隔离、唯一键
冲突的 SQLSTATE `23505` 都按客户端预期返回。协议字段只要错一个，libpq 就
不会给出正常结果。

## 常见追问（准备好了就答得出来）

**"你的 MVCC 和 PostgreSQL 差在哪？"**
PostgreSQL 有 tuple 的 `xmin/xmax`、clog（commit log）、快照 xip 列表；
我这里用同样的可见性规则，但没有 clog（用事务表在内存里维护状态）。
`VACUUM` 是有的：它要求没有并发事务，扫描出当前快照可见的每一版，把
"根元组 + 版本链"重排成每行一条记录，再重建索引；`VACUUM FULL` 能把表搬到
低页配合 `SHRINK` 真正缩文件。自动触发也有了：提交后按"死行数跨过
max(50, 10% × 行数)"的阈值顺手回收，与 PG 的 autovacuum 同形状；
`--autovacuum-interval-ms n` 还能起一个 daemon 回收线程，睡够 naptime 就
自己扫一遍目录，提交点记下欠账时顺手叫醒它——两边的入口用一把非阻塞闸门
互斥，同时判定"该收了"也只有一边真的跑。oldest-xmin 水位也有了：
`TransactionManager.oldest_active_xid` 给出"结局已完全确定"的那条线，
`HeapFile.vacuum_pages` 用它按窗收版本（判据是"对所有活跃事务都不可见"），
一次只做 tombstone + `compact`，不重排页、不重建索引、不改活行 RID——所以这条
增量路径不必等别的活跃事务退出，大表可以一批批地收（`VACUUM <表> PAGES n`
或 `--autovacuum-pages n`），靠每表一个内存游标 `vacuum_cursor_page` 续扫。
死根记录连索引项按 `(key, RID)` 点名摘除，空槽由后续 INSERT 复用；整页复位
与页链摘除仍属整表重排。
进程内 ROLLBACK 也补齐了：并发 DML 模式下页写不记物理原像，事务的第一笔记堆
写就把行级 undo 闭包打开（`capture_row_undo` 自第一笔起常开，不再只属于
SAVEPOINT 路径），`ROLLBACK` 按 LIFO 先撤行 undo、再撤目录 undo，真正撤回
INSERT/UPDATE/DELETE 的旧版本——不撤的话中止版本一直挂在版本链上占空间，
只能等重启恢复才回滚。顺序不能反：闭包按事务进行时的 schema 解码行，目录先
撤的话回滚后同一条记录按旧列序解码直接错位（实测 `DROP COLUMN + INSERT +
ROLLBACK` 报 `ValueError`）。会改行字节布局的语句（ADD/DROP COLUMN、ALTER
TYPE、TRUNCATE 等）在行 undo 在场时仍拒绝；纯目录语句（CREATE INDEX、改
约束可空性/默认值、改名）不动行，回滚安全，照常执行。提交路径则把闭包清空
（提交即冻结，不留内存）。`UPDATE` 仍必须从"快照可见的
版本"出发，不能盲信 newest 指针——否则会从已中止的版本继续，根记录的 `xmax`
永远不会被设置，同一行会同时可见两次。这个 bug 是 20 个种子的随机崩溃测试
抓出来的：固定用例恰好没有覆盖"abort 之后又 update 同一行"。

**"为什么还没有完整的代价模型？"**
因为完整的连接顺序枚举需要先有可靠的基数估算，否则只是把猜测包装成代价。
现在先落地最小底座：`plan/cost.py` 用堆表维护的 `row_count_hint` 做扫描
估算，用可配置选择率估算过滤与连接，并给出嵌套循环/哈希连接的 CPU 代价。
它已经接入 `EXPLAIN`，节点会显示 `rows≈/cpu≈/confidence`，也接入了 3–8 个源
的左深动态规划顺序（逗号连接和纯 INNER 显式链）。索引选择也不再是“规则命中即用”：
候选路径的识别有两条规则（单表等值 + 有索引 → 索引查找；单列范围条件
`>`/`>=`/`<`/`<=`/`BETWEEN` → B+ 树范围扫描）；等值侧还能识别纯 AND 链
覆盖复合索引全部列的情况，按最长键走多列查找。只要混进一个索引没覆盖的
谓词，整条 WHERE 就退回全表扫描 —— 索引路径不挂 Filter，不能悄悄漏谓词。
范围侧还能识别 `a = 1 AND b > 2` 的复合前缀范围：等值列按索引列顺序拼前缀，
执行时复核 `prefix_equal`，因为 `(1, 2)` 这样的下界也会放过 `a = 2` 的行。
同一列上的多个范围条件（`a > 5 AND a < 10`、`a BETWEEN 1 AND 8 AND a > 3`）取交集合并成一个
B+ 树区间：下界取最大、上界取最小，开闭取更严格的一侧；上层 `Filter` 用完整
谓词复核，所以合并只做候选收窄、不会漏行。混入其他列、等值、`OR` 或 `NULL`
的仍退回全表扫描。
等值侧还能识别同列 `IN (v1, v2, ...)` 与等价的 `a=v1 OR a=v2` OR 链：按值去重保序后
逐键点查、对 RID 去重合成一次扫描，代价模型按点查次数摊付树下降；字面量含 NULL、
`NOT IN`、混入异列或其他谓词都退回 Filter。字符串列上的 `name LIKE 'abc%'` 则转成前缀半开范围
`[abc, abd)` 走索引（上界取字符串后继），执行时再按字面前缀复核，防 collation 与进位边界走偏；
模式含中间通配符、`_` 单字符通配、`ESCAPE`、`NOT LIKE`、空前缀或非字符串列的都退回 Filter。
命中后按 B+ 树树高和回堆代价估出索引路径的总代价，与同选择率下顺序扫描 +
过滤的代价比较，命中面太大就让位给顺序扫描。`EXPLAIN` 的 `reason=` 会写出
两边的 `index≈/seq≈` 代价和结论。

索引路径的 B+ 树叶链本身是升序的，所以单表、排序列恰好是索引前导列
且全升序时，`ORDER BY` 不必再排一遍——`Sort` 节点被省掉，`EXPLAIN`
的索引节点会带 `[order=N]`（N 为已满足的前导列数）。
`DISTINCT` 也照样消除：`Distinct` 算子按输入顺序 yield 每个去重键的首行，
删重复行不改变剩余行的相对顺序，索引序在去重后依然成立。
`GROUP BY` 聚合同样消除：`Aggregate` 按组键首次出现顺序 yield，只要
`GROUP BY` 键是简单列且恰好等于 `ORDER BY` 键序列（对齐索引前导列），
组序就等于索引序；`HAVING` 的过滤、`DISTINCT`、投影都夹在中间也仍保序。
表达式分组（`GROUP BY a % 2`）、`ORDER BY` 聚合函数（`ORDER BY COUNT(*)`）、
只按部分分组键排序（`GROUP BY a,b ORDER BY a`）则保留 `Sort`。
`ORDER BY a DESC`、`ORDER BY b`（b 不是索引第一列）、表达式排序、
无 `WHERE` 的全表扫描都保留 `Sort`。

索引路径的正确性用差分测试守着：同一份数据放进两张表，一张建满索引、一张
只有主键（必走全表扫描 + `Filter`），固定谓词矩阵加几百条随机谓词逐行比对，
行序按 tuple 排序后比较。这个办法抓出过两类静默错误——复合等值索引漏掉多余
等值列、以及索引入口绕过类型检查——两者的共同点是"索引接受了谓词却执行得
不严"，结果集悄悄多行或少行，普通功能测试很难发现。
`IN` 列表命中索引时点查键本身按索引键序走：`WHERE a IN (3,1,2) ORDER BY a` 省
`Sort`、计划节点带 `[order=1]`；`ORDER BY a DESC` 也能省（内存点查反向
`sorted(keys, reverse=True)` 即可，不碰 B+ 树前向链），标记 `[order=1 DESC]`。
单值点查与范围扫描的降序仍需 B+ 树反向遍历（要动 crabbing 并发协议），保留
`Sort`；混合排序方向同样保留。无 `ORDER BY` 时仍按书写顺序产出，不改既有契约。
`EXPLAIN` 输出的是真实计划，不是理想计划；`EXPLAIN ANALYZE` 再把每个算子的
实际耗时、行数、循环次数打出来。`EXPLAIN` 会显示 DP 搜索过的状态数，
并在最外层连接下面逐条列出候选顺序的代价（`candidate 1/N* 表名序列: rows≈ cpu≈ total≈`，
带 `*` 的是胜出者，最多列 5 条）——落选顺序不再被丢掉，看计划的人不必再猜
"为什么这个顺序胜出"。这几条候选与 DP 内部比较的是同一个量（`rows + cpu`），
所以它们是决策依据的展开，不是事后复算的漂亮话。回归护栏用
"结果集含重复行、ORDER BY、NULL、外连接"四类约束：候选顺序只影响访问路径，
不改变结果集与顺序语义。单源谓词下推已接入；
范围扫描按索引列前缀比较，忽略键尾自动追加的 RID——否则
`age > 30` 会把 `(30, rid)` 当成大于边界，把 30 本身也扫出来。

**"哈希连接怎么处理 NULL 和重复键？"**
哈希键里有 `NULL` 的右侧行不进哈希表，左侧探测键含 `NULL` 时直接视为无匹配——
这不是优化，是 SQL 语义：`NULL = NULL` 的结果是 `NULL`，不是真。重复键在哈希桶里
存一个列表，探测时全部展开，所以一对多连接不会丢行。连接条件里的非等值部分
（`ON a.id = b.id AND a.x < b.y`）不进哈希键，但在候选行上仍用完整 `ON` 复核，
避免"哈希只保证候选、不保证谓词"的漏判。没有等值键（`WHERE` 里没有跨源
等值、`OR` 条件）时退回嵌套循环，`EXPLAIN` 会显示实际用的是哪一种。

**"`ALTER TABLE ADD COLUMN` 为什么不重写表？"**
重写全表在数据量上来后是停机操作，而且会改变所有 RID、必须重建全部索引。
这里的做法是目录里追加列定义，旧记录保留原来的 `ncols`；解码时发现记录列数
少于表定义，就按新列的 `DEFAULT`（没有默认值则 `NULL`）补齐。于是 DDL 是 O(1)，
旧行可以继续被扫描、更新、建索引；`UPDATE` 或 `VACUUM` 把该行重新编码时，
才写成包含新列的完整格式。代价是同一张表里新旧行格式共存，解码路径必须显式
知道"缺列是合法的"——这也解释了为什么 `decode_record` 有一个 `allow_missing`
开关，而不是默默吞掉所有列数不一致。

**"CTE 在计划里长什么样？"**
`WITH` 不是语法糖：解析器把每个 CTE 存成独立的 `SELECT` 树，绑定阶段按书写
顺序把它们绑成独立计划放进当前作用域；`FROM cte_name` 生成 `CteScan`，它的
child 就是那份计划。后面的 CTE 能引用前面的 CTE，同名的 CTE 遮蔽真实表；
`WITH c(a, b) AS (...)` 可以覆盖输出列名并校验列数与重名。递归 `WITH RECURSIVE`
由 `RecursiveCte` 逐轮执行 seed + 递归项。同一个非递归 CTE 被引用多次时只算一遍：
`CteScan` 第一次引用把 child 物化成行列表，后续引用直接回放（键是绑定后 child
对象的身份，同一次绑定里多次引用共享它）。CTE 都是纯读、没有 `random()`/`now()`，
物化只省重复计算不改结果；`EXPLAIN ANALYZE` 里底层扫描的 `loops=1` 就是证据。
递归 CTE 的占位节点每轮读不同的工作表，被显式排除在物化之外——否则会被钉在
第一轮，递归永不终止。同一名字的 CTE 在两条语句里内容不同也不会串：缓存在每条
语句开始时清空。

**"`INSERT ... SELECT` 为什么要先物化？"**
如果边扫来源边写目标，而来源就是目标表本身，扫描器会读到刚插入的新版本，
表会无限增长。实现里先把来源查询完整物化成元组列表，再逐行写堆和索引；
列数在绑定阶段就与目标列核对，所以空结果也不会绕过 schema 检查。

**"性能怎么样？"**
`bench/results/benchmark.md` 是实测（连跑 3 轮、每轮重复 3 次，取各场景最好成绩；
本机是开发机，后台负载会造成数倍波动，数字只作量级参考）。**读场景现在是"打开一次、
重复查询 N 次"**——此前每个场景都重开数据库，把约 0.04–0.16 s 的冷启动摊进了单次
查询，报出来的"点查 855 行/秒"其实描述的是打开速度，冷启动已单列一行。

修正口径后的数字：扫描约 20 万行/秒，聚合约 17.6 万行/秒；带索引插入 24.0 千行/秒，
**不带索引 25.4 千行/秒——两者几乎没有差别**，这是叶子槽位目录把索引维护成本压到
噪声级的直接证据（改造前同一基准只有 498 行/秒）；索引点查 0.47ms/次，全表扫描
48ms/次（**约 100 倍**）；范围查询（`score >= 99`）走索引 2ms/次，全表 40ms/次
（约 20 倍）；等值连接 2000 订单 × 1000 客户，哈希 82ms 出 2000 行；
`VACUUM` 压实 2000 行（回收 500 个死版本）32ms；冷启动（打开 2000 行库 + 1 次
`COUNT`）约 0.17–0.20s。

另做了一项**解析缓存**：同一条 SQL 反复执行时，解析占单次点查成本的 21.4%
（0.032ms vs 0.149ms），缓存后降到 0.6%，点查 0.149ms → **0.096ms（−35.6%）**。
前提是 AST 不可变：节点是 `frozen=True` 的 dataclass，绑定/执行只改 Catalog
对象，且有测试钉住"执行后缓存 AST 逐字不变"。缓存对**参数化查询**（`$1`）有效，
对每次都换字面量的 SQL 无效——基准里的点查正是后者。

这里有一个我主动做的优化，也是最能讲的一段：最初带索引插入只有 498 行/秒，
cProfile 显示每次插入都调用 `codec.decode` 十几万次——因为叶子页是按
"整页解码成 Python 对象、改完再整页重新编码"的方式实现的。我把叶子改成
**槽位目录 + 页内二分**：记录区从页头向上长，槽位目录从页尾向下长，
插入只搬一段 u16 再把记录追加到页尾，查找只解码命中的几条记录。
同一台机器同一参数，插入从 4.0s 降到 0.47s，9 倍。

改造过程还顺带抓出两个真 bug：叶子链的 next/prev 字段写反了，以及摘除
最左/最右叶时边界邻居的指针没更新。它们之前一直藏着，因为"删空整棵树"
的用例最后只剩根叶，链断了也看不出来。现在 `check_invariants()` 会校验
"叶子链顺序 == 树的中序顺序"，这类错误不可能再溜过去。

**"这个项目最难的部分是什么？"**
恢复。因为它的错误不会在写的时候暴露，只会在"崩溃之后"暴露。我的做法是
把崩溃变成可测试的：绕过缓冲池落盘路径，直接把数据页写到磁盘，模拟
"日志已落盘、数据页没落盘"，然后重开数据库断言结果。这个过程逼出了两个
真实 bug：新页初始化没有写 WAL、目录根指针被元数据页覆盖。

## 演示顺序（如果有人要看现场）

1. `python examples/demo.py` —— 30 秒看完 DDL/DML/索引/聚合/重开校验；
2. `python -m lumendb serve --path ./mydb --port 5432`，另一个窗口
   `psql -h 127.0.0.1 -p 5432 -U lumendb -d lumendb` —— 用原生客户端连；
3. `python -m pytest tests/crash -q` —— 崩溃注入测试；
4. `python -m bench.run --rows 2000` —— 现场跑基准，数字不是抄的。

## 提交前的两件事（只有你能做）

1. `git config user.name` / `user.email` 现在是占位的
   `LumenDB <dev@lumendb.local>`，改成你自己的 GitHub 身份；
2. 在 GitHub 上建一个空仓库，然后
   `git remote add origin <url> && git push -u origin main`。
