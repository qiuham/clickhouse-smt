# SMT 第一版总账（2026-12-23，北京时间）

代码：`main` = `5b642f227`。细节和出处见 `2026-12-20-full-project-fix-plan.md`（下称修复计划）和 `2026-12-19-stateless-official-report.md`（下称 stateless 报告）。

## 一、要用户确认的

| # | 事项 | 影响 | 建议 |
|---|---|---|---|
| 1 | 写入中途表结构变了，这次写入报 `ABORTED ... You can retry this error` | RMT 会成功，我们要重试。`alter_sync = 0` 后马上写最容易碰到；默认 `alter_sync = 1` 时同一客户端不会碰到。官方测试 03518、04161、04329、04538、01079 因此失败 | 接受（方案 2 已批） |
| 2 | 旧结构分片的几种少见情况可能读到旧值（见第二节 1–4） | 审查核对 RMT 共用同一段代码、结果相同 | 接受 |
| 3 | WEKA S3 写完马上换节点读，约 25% 返回 404，最长约 1 秒 | 多机时另一台可能读不到刚发布的分片（推断，没做多机实测） | 上生产前必须先解决 |
| 4 | 仓库 `qiuham/clickhouse-smt` 是公开的，`smt-work` 分支有内部文档 | 扫描过没有密钥，但有内网域名和一个内网 IP | 改成私有 |

## 二、和 RMT 同样存在、没改的

1. `CLEAR COLUMN` 没执行完之前，旧跳数索引按旧值裁剪，`WHERE y = 0` 可能少行；执行完就正确。
2. 旧结构分片跨“RENAME a TO b、DROP b、ADD b”再 ATTACH，b 读到旧值。例外：分区先 FORGET 过时，RMT 恰好正确而 SMT 仍读旧值。
3. 跨表 ATTACH FROM / REPLACE / MOVE、备份恢复会直接带走旧结构分片，目标表没有源表的转换历史。例外：本副本还没加载源分片时，RMT 拒绝 REPLACE，SMT 会从 Keeper 取源并执行。
4. Wide 分片局部改写时，删除后重加的同名列会带着旧文件。
5. Replicated 库放在辅助 Keeper、表在默认 Keeper：正常情况 ALTER 整批失败并报错。不支持这种组合。
6. Replicated 库有多个分片（shard）时，非初始分片 ALTER 重试后可能漏写 `finished`，发起端等到超时。官方 `DDLWorker` 的问题。

## 三、和官方不同或不支持的

| 项 | 说明 |
|---|---|
| 事务 | 不支持（RMT 也不支持） |
| STREAM 读 | 不支持（RMT 支持），没接上 |
| Ordinary 库、`table_readonly` 设置、临时表 | 不支持 |
| 表的盘 | 只能用一个 `s3_with_keeper` 盘 |
| Packed 分片按文件硬链接 | 不支持，已登记 |
| 分片名从 `all_0_0_0` 开始 | 和 RMT 一样，和普通 MergeTree 不同 |

早期审查登记的其它小条目见修复计划第三节、第九节。

## 四、改过的官方文件

相对官方基线 `a6aeb2cf4` 改了 36 个已有文件（SMT 自己的目录不算），多数是挂接点。改动最多的：`InterpreterCreateQuery.cpp` +304，`Context.cpp` +225，`DataPartStorageOnDiskFull.cpp` +75，`InterpreterSystemQuery.cpp` +68，`registerStorageMergeTree.cpp` +47。清单：`git diff --numstat --diff-filter=M a6aeb2cf4 main`。

## 五、验证到什么程度

- 自己的 25 组：r6 上 24 组一遍过，fixfull 重跑 164/0。
- 官方 stateless 全量：用 r1 跑的，之后的改动只补跑了失败项全集和相关集，没有再跑一遍完整全量。SMT 独有失败和 F9 之前的版本逐条对照，除 01114（已修）和第一节第 1 条外，没有稳定的新增失败。
- 审查：agy 第 8 轮放行。openai 第 7 轮不放行，4 条里改了 1 条，其余 3 条即第二节第 1–3 条。
- **没做**：多机部署、长时间高负载、性能、WEKA 故障下的表现。
- 已知零星现象：`step12` 偶尔“没从同伴取分片”，改从 S3 读，数据正确；F9 之前也有，未命中的具体原因没查。
