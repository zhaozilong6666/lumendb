# 自驱顾问 A/B 闭环基准（holdout / 代价门控 / 实测回放）

把本轮新增的能力串成一条可复现流水线：

```
CAPTURE WORKLOAD TO train HOLDOUT test     -- 按语句 SHA-256 确定性 70/30 划分
REPLAY WORKLOAD FROM test REPORT before    -- 调优前逐条耗时基线
ANALYZE t + TUNE INDEXES VERIFY test REPORT cost   -- 留出集代价 A/B 门控
REPLAY WORKLOAD FROM test BASELINE before REPORT after  -- 调优后逐条耗时 A/B
SHOW COLUMN PAIR STATISTICS                -- 列对相关因子可观测
```

复现：`./.venv/Scripts/python.exe bench/advisor-ab-bench.py`（20000 行乱序 `t(id, v)`，
训练 40 条单列等值查询，确定性留出 13 条；本机实测）。

| 指标 | 调优前 | 调优后 | 说明 |
| --- | --- | --- | --- |
| 训练/留出划分 | — | 27 / 13 | `CAPTURE ... HOLDOUT`，不重不漏 |
| 绑定估计总代价 | 260028.6 | 108.6 | `TUNE INDEXES VERIFY` 确定性门控，保留 2 个索引 |
| 单条估计代价 | 20002.2 | 8.4 | `REPORT cost.jsonl` 逐条可核 |
| 实测逐条耗时合计 | 1251.5 ms | 1214.8 ms | `REPLAY ... BASELINE`；改善 0 / 回归 0 |

**为什么估计代价大幅下降、墙钟却基本持平？** 这张表同时带页级 zone map 与
q-gram 指纹剪枝：裸表 `SeqScan` 已能 `pages_pruned=5`，单条点查 `actual time≈0.10 ms`，
建索引后 `IndexScan` 为 `0.00 ms`——两者差在微秒级，被 Python 调度与采样噪声淹没。
同时，解耦 `MIN_PREDICATE_SELECTIVITY` 后冷启动高 NDV 点查估计从 200 行
收敛到 1 行，估计代价的数字本身比此前更贴近实际。
结论是两层评估互补：

- **确定性代价门控（VERIFY）**适合做建/删索引的准入与回滚判据：不受机器噪声影响，
  能拦住"误删在用索引"这类代价翻倍的动作（见 `test_tune_verify_oracle.py`）。
- **墙钟回放（REPLAY REPORT/BASELINE）**测的是真实延迟：在剪枝收益饱和的小/中表上
  可能不显著甚至抖动，在更大数据、冷缓存或复杂谓词上才显现；回归计数给人工复核
  留出抓手，不把噪声当收益。
- 列对统计视图为 0 条属预期：训练 workload 只有单列等值，没有同 Scan 的列对共现。
