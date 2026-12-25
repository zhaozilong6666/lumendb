# LumenDB 文献地图：论文驱动的可信执行与测试创新

检索日期：2026-12-24。检索契约：围绕 LumenDB 当前四个发力点（规划器语义、差分/一致性测试、崩溃恢复、复制与时间维度）做定向检索，不追求穷尽。数据源：OpenAlex / Crossref / arXiv Atom API（通过 `domain_search` 与 `export.arxiv.org`）；Semantic Scholar 返回 HTTP 429、部分 arXiv 查询超时，缺口如实记录。以下每篇附 `evidence.quote`（来自检索返回的摘要/题录，非全文精读）与 `source_anchor`。

## 逐篇证据卡片

### 1. 条件感知数值 oracle（已落地）
- Mandarapu, M., & Kunkunuru, S. (2026). *Bounded, Indeterminate, or a Bug: A Condition-Aware Oracle for Differential Testing of SQL Aggregates*. arXiv:2609.00381. `source_anchor`: `https://export.arxiv.org/api/query?id_list=2609.00381`（摘要）
- `evidence.quote`: "Ground truth is the exact rational value of the stored doubles -- arithmetic, not another engine -- and each discrepancy is classified exact, bounded, or indeterminate."；"SUM and AVG are the linear case p=1; variance is p=2 for the one-pass algorithm and p=1 for Welford."
- LumenDB 映射：`lumendb/plan/binder.py:409-413` 的方差走 Welford；`tests/unit/test_numeric_oracle.py` 用 `fractions.Fraction` 精确有理数作 ground truth，按 `C_A(n,u)·κ^p` 分类，并验证单遍 `E[X²]−E[X]²` 在高偏移窄方差区落入 indeterminate。这消除了差分 fuzz 对浮点聚合只能用 epsilon 拍脑袋的缺口。

### 2. 计划差分 oracle（规划器改革的直接依据）
- Ba, J., & Rigger, M. (2024). *Keep It Simple: Testing Databases via Differential Query Plans*. PACMMOD. doi:10.1145/3654991. `source_anchor`: OpenAlex/Crossref 题录。
- `evidence.quote`: "Query optimizers perform various optimizations, many of which have been proposed to optimize joins. It is pivotal that these optimizations are correct, meaning that they should be extensively tested."
- Ba, J., & Rigger, M. (2023). *Testing Database Engines via Query Plan Guidance*. ICSE. doi:10.1109/icse48619.2023.00174.
- Kossmann, J., Papenbrock, T., & Naumann, F. (2021). *Data dependencies for query optimization: a survey*. The VLDB Journal. doi:10.1007/s00778-021-00676-3. `evidence.quote`: "other optimization techniques are based on more advanced metadata including da[ta dependencies]"（题录摘要截断）。
- LumenDB 映射：ORDER BY 消除排序早期靠按形状加分支，已在 `29a4f3a` 改为通用顺序属性（`delivered_ordering` / `request_ordering`，见 `lumendb/plan/binder.py:2079-2094`），与数据依赖驱动的优化方向一致。下一步缺口是计划差分 oracle：不只比对最终行集，还要比对"打开/关闭单项改写"后的计划输出，逐项定位哪条优化引入了语义差异。

### 3. SQL 规范符合性参照模型
- Liu, S., Tian, C., Sun, J., et al. (2024). *Conformance Testing of Relational DBMS Against SQL Specifications*. arXiv:2406.09469. `source_anchor`: `https://export.arxiv.org/api/query?id_list=2406.09469`
- `evidence.quote`: "we have formally defined the semantics of SQL and implemented them in Prolog. Then, the Prolog implementation serves as the reference RDBMS, enabling differential testing on existing RDBMS."；"In total, our approach uncovered 19 bugs and 11 inconsistencies, which are all related to violating the SQL specification or missing/unclear specification"
- LumenDB 映射：审查报告抓到的 lookup 家族静默错结果（NULL 三值逻辑、类型强制、未覆盖谓词）正是"测试用例枚举永远追不上 SQL 语义"的实证。已在 `eced52f` 用残余 Filter 从结构上收口；`tests/unit/test_three_valued_logic_oracle.py` 进一步用纯 Python 独立实现三值逻辑与类型强制参照求值器，并抓到 `(a=3) OR (a=3.0)` 走索引时 `coerce` 漏捕 `TypeMismatchError` 的分歧。

### 4. 生成覆盖与语言有效性
- Zhong, R., Chen, Y., Hu, H., et al. (2020). *SQUIRREL: Testing Database Management Systems with Language Validity and Coverage Feedback*. CCS. doi:10.1145/3372297.3417260.
- `evidence.quote`: "current mutation-based fuzzers cannot effectively test database management systems (DBMSs), which strictly check inputs for valid syntax and semantic"
- Liang, Y., & Hu, H. (2025). *Parser Knows Best: Testing DBMS with Coverage-Guided Grammar-Rule Traversal*. arXiv:2503.03893. `source_anchor`: `https://arxiv.org/abs/2503.03893`（题录见 `domain_search` scholar/OpenAlex；arXiv 正文抓取被本机 SSRF 策略拦截，仅取题录）。
- Guo, Y., Li, D., Liu, Q., Liang, J., Wu, Z., et al. (2026). *OraclePlate: Detecting Logic Bugs in DBMSs via Cascaded Rewriting-Based Test Oracle Composition*. PACMMOD / SIGMOD 2027. doi:10.1145/3856360（检索日期 2026-12-25；`source_anchor`: `https://doi.org/10.1145/3856360`，题录见 ACM / SIGMOD 2027 accepted papers / WingTecher Lab）。
- Xiang, Z., Zhong, S., & Rigger, M. (2026). *Detecting Join Bugs in Database Engines via Join Implication Reasoning*. PACMMOD / SIGMOD 2026. doi:10.1145/3802036（检索日期 2026-12-25；题录见 ACM / NUS TEST Lab / Semantic Scholar）。
- `evidence.quote`（OraclePlate 题录/摘要片段）: "cascaded rewriting-based test oracle composition ... breaks through the limitation that existing methods can only apply a single equivalence transformation in isolation"；JIR 摘要片段: "a novel, general, and effective technique for finding join logic bugs across all common join types, under arbitrary join predicates"。
- LumenDB 映射：两者共同指向多表等价类重写与去重规则的独立参照检查。已落地 `tests/unit/test_cascaded_join_rewrite_oracle.py`：把 5 条可靠等价规则（INNER JOIN ON↔WHERE 谓词上提/下推、DISTINCT↔GROUP BY 去重、IN 子查询↔相关 EXISTS、三值 De Morgan）随机级联 2–3 步，逐步对照基查询的行序/行集/错误类型并校验 EXPLAIN 区分度；另以 JIR 的多重集包含性质检查加严谓词后的连接结果必须是基查询的子多重集（不含 LIMIT 窗口偏移）。2 个测试 1.36s，纳入 `oracles` 门禁。
- LumenDB 映射：`tests/unit/test_query_fuzz_oracle.py` 的 600 组随机查询是"固定模板 + 固定种子"，覆盖反馈缺失；已新增 `tests/unit/test_coverage_guided_fuzz_oracle.py`：把查询拆成可变异的语法规则（WHERE 原子/连接词/SELECT 形状/ORDER BY/LIMIT），用 `sys.settrace` 采集 `lumendb/plan/binder.py` 真实行覆盖作为灰盒反馈，优先变异带来新行的种子并保留稀有覆盖个体；每条生成查询同时过索引全开/全关计划差分，并对照同预算无反馈随机生成验证覆盖增益。该方向已闭环落地并纳入 `oracles` 门禁。进一步在 `tests/unit/test_complex_grammar_fuzz_oracle.py` 把覆盖反馈扩展到 JOIN（INNER/LEFT）、窗口函数（ROW_NUMBER/RANK/SUM/COUNT OVER）与子查询（IN/EXISTS/标量子查询），同时采集 `lumendb/plan/binder.py` 与 `lumendb/plan/nodes.py` 的真实行覆盖，每轮从加权语料变异 6 个候选贪心选新增代码行最多者做索引/顺序计划差分，80 例 3.6s 且覆盖严格优于同预算无反馈基线。

### 5. 崩溃一致性与有界崩溃点搜索
- Mohan, J., Martinez, A., Ponnapalli, S., et al. (2018). *Finding Crash-Consistency Bugs with Bounded Black-Box Crash Testing*. arXiv:1810.02904. `source_anchor`: OpenAlex/Crossref 题录（OSDI'18）。
- `evidence.quote`: "We present a new approach to testing file-system crash consistency: bounded black-box crash testing (B3). B3 tests the file system in a black-box manner using workloads of file-system operations."
- LumenDB 映射：`tests/stress/test_power_cut_fuzz.py` 已在做掉电模糊测试；`a68e991` 的 `WAL.atomic_group` 正是从"切在多条 UPDATE 中间"的崩溃点里抓出来的半页问题。B3 的启发是把 adhoc 切点换成按等价类有界枚举（事务边界、组提交边界、checkpoint 边界）；已落地 `tests/stress/test_b3_equivalence_class_crash_oracle.py`：干跑标注每个 fsync 的语义区间，归入 8 个必备等价类（自动提交末尾 / 语句内部 / 显式 COMMIT / ROLLBACK / VACUUM / CREATE INDEX / checkpoint / 建表 DDL），逐类逐点 × 4 档撕裂（0/0.25/0.5/0.75）核对恢复精确等式、外键无悬空、结构完整与幂等，4 个 fraction chunk 共 9.9s。
- Nguyen, L.-D., Alhomssi, A., Ziegler, T., et al. (2026). *Autonomous Commit and Commit Causality Clocks*. TODS. doi:10.1145/3859374（去中心化日志与提交因果，作为 WAL 组提交长期演进参照）。

### 6. 分布式/复制同步故障与线性历史
- Fang, C., Liang, J., Wu, Z., et al. (2025). *DepState: Detecting Synchronization Failure Bugs in Distributed Database Management Systems*. PACMSE. doi:10.1145/3728965.
- Zhou, Z., Liu, S., Wei, H., et al. (2026). *Distribution-Aware Distributed Database Testing (Extended Version)*. arXiv:2609.18501.
- Raghav, K., Hassan, A., Kattikat, B. S., et al. (2026). *Generalizing and accelerating consistency checking for non-transactional distributed storage systems*. arXiv:2608.17388.
- Fu, Z., Bai, J., Feng, H., Chen, K. (2026). *One DBMS, Two Modes, and a Bunch of Bugs: Catching Logic Bugs in Distributed DBMSs via Differential Testing*. PACMMOD 4(1), doi:10.1145/3786673（检索日期 2026-12-25；`source_anchor`: `https://doi.org/10.1145/3786673`，题录与摘要片段见 Semantic Scholar / rmarcus DB scholar，全文抓取被本机 SSRF 策略拦截）。
- `evidence.quote`（arXiv:2609.18501 摘要）: "Existing testing approaches, largely designed for centralized DBMSs, often fail to explore diverse distributed execution behaviors and suffer from low executability of generated test queries"
- `evidence.quote`（doi:10.1145/3786673 题录/摘要片段）: "DistSQL differential-tests a DBMS in centralized vs distributed modes, using the former as a correctness oracle to expose distributed-only logic bugs"；"distributed diversity oriented database state mutation to expose distribution specific behaviors"。
- LumenDB 映射：近期两次 Windows CI 偶发失败（热点行等锁超时、看门狗重启竞态）都发生在复制/心跳同步层；确定性重放已覆盖 200 seeds × 5 场景，并已补齐实时偏序线性一致性 checker（`test_replication_linearizability.py`）与看门狗同步故障注入（`test_watchdog_fault_injection.py`），而非单纯调超时阈值。结合 DepState 的同步故障视角进一步做异步 WAL 乱序探针，真实抓到一类静默分叉：`Replica.apply` 按到达顺序找事务边界，批尾先到的 COMMIT 被当成边界先应用，`applied_lsn` 直接跳到批尾，早于它的记录永不再拉取，副本静默停在全空表且 `lag_from_server == 0`。已在 `lumendb/replication/replica.py:533-547` 按 LSN 排序后再找边界并在归入暂存区前校验连续性；`tests/stress/test_async_wal_reorder_oracle.py` 以 10 个乱序/重传/缺口用例固化回归并纳入 `oracles` 门禁。DistSQL 的「单节点参照 vs 分布模式」思路进一步映射为 `tests/stress/test_primary_replica_differential_oracle.py`：单节点主库作参照，主库 + 副本作被测模式，按三种 WAL 同步边界（整批 / 2–3 条小分片 / 混合）逐阶段执行同一批 DDL/UPDATE/DELETE/NULL/索引变更，随后用 15 条覆盖索引、三值逻辑、聚合、窗口、JOIN、子查询与统计函数的探针查询逐条比对行集、行序与错误类型，并含半事务/漏提交两个负向对照。
- 多分区故障组合映射：2026 SIGOPS *Understanding and Detecting Atomicity Violation Bugs in Distributed Database Transaction Mechanisms* (doi:10.1145/3828523.3857096) 强调多节点事务机制原子性违例，配合 DepState / DistSQL 的故障组合视角落地 `tests/stress/test_multipartition_reader_oracle.py`：3 个独立副本线程在每轮提交后各自注入倒序、洗牌、重传、丢中间、小分片故障并作为并发读者读取同一行，要求读到的版本序列是主库提交序列的非回退前缀、故障清除后精确收敛；负向对照证明单调性检查器能拒绝版本回退与凭空版本。测试中同步屏障用 `threading.Barrier` 而非可复用 `Event`：后者在线程跑完本轮、主库尚未 clear 时会被下一轮 `wait` 立刻放行，造成单轮消耗两次迭代、故障轮次与提交错位。
- 组提交因果时钟映射：Nguyen et al., *Autonomous Commit and Commit Causality Clocks: Building Blocks for Logging and Recovery on Modern Hardware* (ACM TODS 2026, doi:10.1145/3859374；SIGMOD 2025, doi:10.1145/3725328) 提出用去中心化提交因果时钟追踪日志依赖。落地 `tests/stress/test_group_commit_causality_oracle.py`：慢 flush + Barrier 把 10 个并发写者的隐式事务 COMMIT 合并进同组提交，追加一个真实时间严格在后的写者，验证组提交确实发生（flush 次数 < 写者数）、WAL COMMIT 顺序与 `commit_time_us` 严格递增、真实时间先后不反转、恢复后提交时刻从 WAL 还原，并用交换时钟与扭曲真实时间两个负向对照证明判据非空。
- 中间结果等价表示映射：*Detecting DBMS Bugs by Constructing Equivalent Representations of Intermediate Query Results* (arXiv:2608.30385, 2026-08-31) 对同一中间查询 I 与引用查询 Q(x) 构造 VIEW / CTE / 临时表等价变体并比对行集与错误。本库无 TEMP TABLE，以 FROM 派生表替代，落地 `tests/unit/test_intermediate_repr_oracle.py`：12 个中间查询 × 8 个引用查询 = 96 组三路差分（含过期 VIEW 与 CTE 列名重命名两个负向对照）。首轮即抓到 `lumendb/plan/binder.py` 的 `_build_window_node` 把 `_window_passes` 列表直接交给 `Window.specs`，外层 `bind_select` 的 `reset_aggregates()` 原地清空该列表，导致 CTE 窗口列消失、引用 `rn` 的投影抛 `IndexError`；改为传副本后固化回归测试。

- 语句级改写等价映射：*SQL-RewriteBench* (arXiv:2607.09251, 2026-07-10) 的 180 例发布集高频机会原子包括 Redundant CTE boundary (45)、Dialect wrapper (18)、Sort elimination (16)、Set-operation structure (13)、Window recomputation (13)，指标强调 Result Consistency 与 UnsafeRewrite Rate。落地 `tests/unit/test_sql_rewrite_equivalence_oracle.py`：31 组安全语句级改写 × 4 个数据集（clean / nulls / all_null / empty）逐条比对行集、行序与错误类型，并用 7 组经典不安全改写（UNION vs UNION ALL、EXCEPT vs EXCEPT ALL、NOT IN 子查询含 NULL、窗口分区相关标量子查询含 NULL、LIMIT 下推、LIMIT vs RANK 并列、COUNT(*) vs SUM(1) 空集）作负向对照，要求至少被一个数据集检出，证明判据非空。

- 快照隔离依赖图映射：Kingsbury & Alvaro, *Elle: Inferring Isolation Anomalies from Experimental Observations* (PVLDB 14(3):268-280, 2021, doi:10.14778/3430915.3430918；arXiv:2003.10554) 从客户端可观测历史构造 Adya 依赖图（WW / WR / RW），按环中边类型区分 G0、G1c、G2-item。落地 `tests/stress/test_snapshot_isolation_graph_oracle.py`：在快照隔离下断言无 G0 / G1c 且每次读等于 BEGIN 时已提交的最新版本（快照新鲜度），用真实写偏斜历史验证 G2-item 分类（SI 允许但不是 G1c），用同写一行验证 first-committer-wins，用 3 写者 + 1 快照读者 × 8 轮随机交错验证快照新鲜度，附 G1c 环与陈旧读两个合成负向对照。

- 基数估算一致性映射：CERT, *Finding Performance Issues in Database Systems Through the Lens of Cardinality Estimation* (ICSE 2024, doi:10.1145/3597503.3639076) 用基数估算的结构性质暴露优化器缺陷，而非要求估算精确。落地 `tests/unit/test_cardinality_consistency_oracle.py`：5 组数据规模/偏斜 × 9 类单调性与等价一致性不变量、120 组随机谓词对的 AND/OR 格律、UNION ALL 可加性与内连接上界，附颠倒估算负向对照。首轮即在 4 秒内抓到 `lumendb/plan/binder.py` 的 `_predicate_selectivity` 把同列范围条件当独立事件相乘，导致 `est((id>=10 AND id<=40) OR (id=7))` 低于 `est(id>=10 AND id<=40)`（OR 倒挂）；改为同列取较窄选择率后固化回归测试。

### 7. 确定性仿真与架构参照
- Zhou, J., Xu, M. R., Shraer, A., et al. (2021). *FoundationDB: A Distributed Unbundled Transactional Key Value Store*. SIGMOD. doi:10.1145/3448016.3457559（cited 109；确定性仿真测试的代表系统）。
- Kaufmann, M., Fischer, P. M., May, N., et al. (2014). *Benchmarking Bitemporal Database Systems: Ready for the Future or Stuck in the Past?* EDBT/ICDT. doi:10.5441/002/edbt.2014.80；Neelamegam, G., Bhogal, J., Samimi, P., et al. (2026). *Comprehensive insights into bitemporal databases: a PRISMA-guided systematic literature review*. doi:10.1007/s42488-026-00162-x。
- LumenDB 映射：双时间轴（AS OF SYSTEM TIME / FOR VALID_TIME）与 Allen 区间谓词已落地，可对照 SQL:2011 与双时态基准补语义一致性用例。

## 跨论文归纳：两类缺口与 LumenDB 创新坐标

| 维度 | 论文主流做法 | LumenDB 现状 | 可执行增量 |
|---|---|---|---|
| 结果正确性 | 规范参照 / 计划差分 / 覆盖反馈语法规则遍历 / 级联重写与连接蕴含 / 条件感知数值 oracle | Python 参照 fuzz + 覆盖反馈语法规则模糊（`test_coverage_guided_fuzz_oracle.py`）+ 复杂语法覆盖反馈模糊（`test_complex_grammar_fuzz_oracle.py`，JOIN/窗口/子查询）+ 级联重写与连接蕴含（`test_cascaded_join_rewrite_oracle.py`，OraclePlate + JIR）+ 条件感知数值 oracle + 计划差分 oracle（`test_plan_differential_oracle.py`）+ NULL 3VL/类型强制独立参照求值器（`test_three_valued_logic_oracle.py`） | 覆盖更多改写开关（集合运算/窗口/CTE 归约） |
| 崩溃一致性 | B3 有界崩溃点等价类、原子日志组、因果时钟 | 掉电 fuzz + `WAL.atomic_group` + `test_bounded_crash_equivalence.py`（85 次 fsync × 完整/撕裂 = 170 个断电点穷举 + 版本单调性）+ `test_b3_equivalence_class_crash_oracle.py`（8 类语义边界 × 4 档撕裂，覆盖自动提交/语句内部/COMMIT/ROLLBACK/VACUUM/DDL/checkpoint）+ `test_group_commit_causality_oracle.py`（10 并发写者组提交 + 真实时间后写者，验证 `commit_time_us` 单调与真实时间偏序、恢复还原、双负向对照） | 崩溃点扩展到异步提交与副本组提交交叉 |
| 复制可靠性 | 同步故障注入 + 历史线性一致性检查 | 200 seeds × 5 场景确定性重放 + quorum 单测 + `test_replication_linearizability.py`（实时偏序 DFS checker，主库/双副本/换主/多写者并发历史/网络分区 + 两候选并发换主与围栏拒绝，附负向对照）+ `test_watchdog_fault_injection.py`（心跳中断/抖动/回调异常/自停/重启竞态）+ `test_async_wal_reorder_oracle.py`（LSN 倒序/交换/重传/丢中间/随机乱序 10 例，验证不静默分叉且缺口显式拒绝，纳入 `oracles` 门禁）+ `test_primary_replica_differential_oracle.py`（DistSQL 式单节点主库 vs 主备集群差分：3 种 WAL 同步边界 × 15 条探针查询逐条比行/序/错误类型，含半事务与漏提交负向对照）+ `test_multipartition_reader_oracle.py`（3 副本分区 × 5 组合传输故障下并发读者单调前缀与故障清除后收敛，附负向对照） | 组提交提交时刻传播到副本时间轴 |
| 规划器结构 | 通用物理属性（序/数据依赖/基数）驱动改写 | `29a4f3a` 已落地 `delivered_ordering`/`request_ordering` 通用顺序属性；`test_plan_differential_oracle.py` 覆盖 57 条 SQL 形状 + 6 个索引识别器单开关差分；`test_join_rewrite_toggle_oracle.py` 覆盖谓词下推/连接重排/顺序消除 3 项非索引改写单开关差分；`test_cardinality_consistency_oracle.py` 覆盖 120 组随机谓词 AND/OR 格律并抓到同列范围 AND 独立性假设导致的 OR 估算倒挂 | 覆盖更多改写开关（集合运算/窗口/CTE 归约） |

**优先级结论**：P0 计划差分 oracle + NULL 3VL/类型强制独立参照求值器（对应审查报告最值钱的索引路径语义问题）已落地，两者共抓到 4 处索引识别器 `coerce` 未捕获 `TypeMismatchError` 的语义分歧并已修复；P1 数值 oracle 已推广到双变量 CORR（精确有理数参照 + 单遍协方差对照），24 个语义 oracle 文件已全部纳入 `.github/workflows/ci.yml` 的 `oracles` 门禁；P2 有界崩溃点穷举（170 个断电点 + 版本单调性）、B3 语义等价类崩溃切点枚举（8 类边界 × 4 档撕裂）、复制历史线性一致性 checker（实时偏序 DFS + 主库/双副本/换主历史）、看门狗故障注入（心跳中断/抖动/回调异常/自停/重启竞态）、并发多写者线性一致性历史（重叠写区间 + 主库/副本并发读）与异步 WAL 乱序 oracle（抓到并修复批尾 COMMIT 先到导致的应用游标跳跃静默分叉）、DistSQL 式单节点主库 vs 主备集群差分 oracle、多分区故障组合 + 并发读者单调一致性 oracle、组提交因果时钟 oracle 均已落地。SQUIRREL / Parser Knows Best 式覆盖反馈驱动语法规则生成已扩展到 JOIN/窗口/子查询语法规则；OraclePlate 式级联重写 + JIR 式连接蕴含已覆盖多表等价类重写与去重规则。剩余方向：覆盖更多改写开关（集合运算/窗口/CTE 归约）、把组提交因果时钟传播到副本时间轴。

## 检索局限
- Semantic Scholar 在多次查询中 HTTP 429；arXiv 检索接口偶发 12–25s 超时，故部分论文只取题录与摘要，未做全文精读。
- 未做引用图穷尽遍历（>50 次调用），论文清单为定向种子集，不代表该领域完整综述。
