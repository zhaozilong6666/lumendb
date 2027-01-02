# 自驱顾问鲁棒性基准（生成物）

运行：`D:\projects\lumendb\.venv\Scripts\python.exe bench/advisor-robust-bench.py`

固定种子 7、4000 行、单次临时库，所有数值由脚本生成。

- CAPTURE: CAPTURE WORKLOAD: 41 条，训练 35 → <tmp>\train.jsonl，留出 6 → <tmp>\test.jsonl（按模板）
- INDEX BENEFIT: INDEX BENEFIT: 3 个候选（净收益 > 0 建议建）
  - id: score=90, read_gain=3994.60, write_penalty=0.00, net=3994.60, 建议建
  - v: score=18, read_gain=3710.03, write_penalty=0.00, net=3710.03, 建议建
  - c: score=15, read_gain=0.00, write_penalty=0.00, net=0.00, 不建议
- TUNE VERIFY: TUNE INDEXES: 2 个索引已建，0 个跳过，0 个未用索引已删；A/B 估计代价 8186.3 → 481.7（保留）
  - notice: Esc 早停：第 3 轮边际收益 0.00 ≤ tolerance=0.15 × 首轮收益 3994.60（预算 3，后续 0 个候选不再评估）
- WRITE COST: INDEX WRITE COST: 2 个索引，[('t', 'ix_t_id', 0, 0, '窗口内未动'), ('t', 'ix_t_v', 0, 0, '窗口内未动')]
- DRIFT(稳定): WORKLOAD DRIFT: JSD=0.0773（稳定），JSD=0.0773
- DRIFT(新模板): WORKLOAD DRIFT: JSD=0.3675（显著漂移），JSD=0.3675
- EXPLAIN ROBUST: EXPLAIN ROBUST: 5 个选择率探测点，代价 36800.0~348800.0，遗憾比 9.48x（敏感）
- NDV CALIBRATION: [('skew', 'x', '0.3367', 1)]
- 桶内四分位范围估计: 实际 0 行，四分位 57 行，均匀插值 226 行
