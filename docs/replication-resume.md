# 基准备份的断点续传（2026-12-13）

## 结论先说

`WALClient.backup_to(target, resume=True)` 会在中断之后只补剩余字节，得到的数据
文件与"一次收完"逐字节相同。续传的**身份是服务端下发的快照 token**，不是
`checkpoint_lsn`；主库换了快照（哪怕只多一条提交）或重启过，就整份重传。

`Replica.rejoin_from_server(..., resume=True)` 与 `lumendb rejoin --resume` 在
"目标目录里只有半份下载"时接着收，不归档。

## 为什么需要它

基准备份是整个复制链里唯一"整份数据文件"级别的传输。副本第一次加入、或者
旧主库重新加入（`rejoin_from_server` 必须全量，理由见
`docs/roadmap.md` 的"旧主库重新加入"）时都要传一整份。中断一次就从头再传，
代价是线性的；但续传做错比不做更危险——拼出一个"看起来完整"的坏文件，副本
会带着主库不认的数据继续服务。所以设计上优先保证"宁可多传，不能拼"。

## 一个踩过的坑：`checkpoint_lsn` 不能当身份

第一版用 `resume_from == checkpoint_lsn` 判断"这是不是同一份快照"，依据是
"主库没有新提交时 checkpoint 不变"。**这个依据是错的**：
`Database.snapshot_file` 每次调用都先跑一次 `checkpoint()`
（`lumendb/storage/recovery.py:396`），而 `checkpoint()` 每次都会写一条新的
CHECKPOINT 记录并推进 `meta.checkpoint_lsn`。所以：

- 每次快照的 `checkpoint_lsn` 都不同，判据永远为 false，续传永不命中；
- 两次独立快照**不会逐字节相同**，实测差异只有一处：

```
lsn 65326 65351 sizes 20480 20480 equal False
num diffs 1 first [40]
page0 a ...0000000000000082a200000000000000000000000000002eff000...
page0 b ...0000000000000082a2000000000000000000000000000047ff000...
```

偏移 40 就是元数据页里的 `checkpoint_lsn` 字段。这条实测同时说明：**逐字节
相等只可能来自"复用同一份缓存"**，这也是测试里所有期望值的来源。

## 现在的协议

服务端（`WALServer._handle_backup_stream`）：

1. 请求带 `resume_token` + `offset` 且与缓存槽里的 token 相同、offset 落在
   `[0, total_bytes]` 内 → 复用缓存的那份临时文件，回 `resume_ok=true`、
   `offset=<请求的 offset>`。
2. 否则新拷一份快照（`snapshot_file`），`offset=0`、`resume_ok=false`，并把
   这份登记进缓存槽、生成 `uuid4().hex` 的 token。
3. `backup_begin` 永远带 `snapshot_token`（缓存里当前那份的 token）、
   `checkpoint_lsn`、`offset`、`total_bytes`、`resume_ok`。
4. 缓存**只留一份**：新快照顶掉旧的，旧临时文件立刻删；`stop()` 时收走最后
   一份。多留几份会让长期运行的主库攒一屋子快照文件，而并发续传两份不同快照
   本身也没有意义。
5. 先 `open()` 拿到读句柄再登记缓存：登记后别的请求可能顶掉并删除这份文件，
   句柄在手就不会读到半截。

客户端（`WALClient.backup_to`）：

- 进度文件是 `<name>.part.progress`，内容三段：`<token> <offset> <checkpoint_lsn>`
  （第三段只用于诊断）。
- **只信进度文件里的 offset，不按 part 文件大小续**。崩在 `write()` 与写进度
  之间时 part 会比进度多出半块；按文件大小续会让服务端跳过那半块，而半块的
  完整性没人校验过（CRC 是按块算的），跳过后文件中间少一截且没人发现。
- 进度文件坏掉 / 没有 token / offset 越界 → 整份重传，绝不猜偏移。
- `resume=True` 时失败**保留**残片与进度（下一次正靠它们接着收）；默认
  `resume=False` 保持原语义（失败即清干净，免得用户以为 `.part` 是有效数据）。

## 边界（明确不做）

- **不跨服务端重启续传**：缓存槽在内存里，重启即失效，旧 token 不被认，
  客户端整份重传。保留跨重启的缓存意味着快照临时文件要落盘并做清理策略，
  收益（少传一次）远小于复杂度与"残留文件越攒越多"的风险。
- **不省主库那次 checkpoint 与拷贝**：续传省的是网络字节，不是主库的写冻结。
- **不并发多份快照**：一份缓存槽，同一时刻只能续一份。
- **不解决"跨快照拼接"**：本来就不允许，判据是 token 相等，不是字节相等。

## 测试

`tests/unit/test_replication_resume.py`（11 例）：

| 用例 | 钉住什么 |
| --- | --- |
| `test_resume_receives_only_the_tail` | 只补剩余字节，结果与快照逐字节相同，残片清干净 |
| `test_resume_is_refused_when_the_snapshot_changed` | 换了快照就整份重传，不拼 |
| `test_progress_file_bounds_trust_the_recorded_offset` | part 比进度长时从进度续，不吞半块 |
| `test_corrupt_progress_file_falls_back_to_a_full_copy` | 进度文件坏了退化成整份 |
| `test_resume_off_by_default_leaves_no_part_files` | 正常路径不留残片 |
| `test_resume_failure_keeps_the_pieces_for_the_next_attempt` | 失败保留残片，下次才续得上 |
| `test_resumed_file_opens_as_a_replica` | 续传拼出来的文件真能当副本打开读到数据 |
| `test_snapshot_cache_keeps_only_one_copy` | 缓存只留一份，旧的被删 |
| `test_server_restart_forces_a_full_copy` | 服务端重启后旧 token 不被认 |
| `test_rejoin_resumes_a_half_finished_download` | rejoin 在半份下载时不归档、接着收 |
| `test_rejoin_without_resume_still_archives` | 不开续传时保持"重新加入必须全量"的归档语义 |
