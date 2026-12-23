# SMT 第一版总账（2026-12-23，北京时间，第 3 稿）

代码：`main` = `74de939e5`。第 1 稿对应 `5b642f227`。
细节：设计原理审查 `2026-12-23-design-principle-review-result.md`；痕迹审查 `review-{openai,agy}-traces-1.md`；F9 设计 `2026-12-23-f9-v4-design.md`；修复计划 `2026-12-20-full-project-fix-plan.md`。

## 一、要用户确认的

| # | 事项 | 影响 | 建议 |
|---|---|---|---|
| 1 | 写入途中表结构变了：普通写入照常成功；轻量更新用新结构自动重算，最多 3 次 | 只有这两种情况还会报“可以重试”：写入期间跨过的 ALTER 记录已被清掉（默认保留最近 100 条已完成的变更）；轻量更新连续 3 次都碰上结构变化 | 接受。替换了原来的 F9 方案 2 |
| 2 | 旧结构分片的几种少见组合可能读到旧值（第二节） | 和 RMT 用同一段代码 | 接受 |
| 3 | WEKA S3 写完马上换节点读，约 25% 返回 404，最长约 1 秒 | 多机时另一台可能读不到刚发布的分片（推断，没做多机实测） | 上生产前必须先解决 |
| 4 | 仓库 `qiuham/clickhouse-smt` 是公开的，`smt-work` 分支有内部文档 | 没有密钥，但有内网域名和一个内网 IP | 改成私有 |

## 二、和 RMT 同样存在、没改的

1. `CLEAR COLUMN` 没执行完之前，旧跳数索引按旧值裁剪，`WHERE y = 0` 可能少行；执行完就正确。
2. 旧结构分片跨“改名 a 为 b，再新加一个 a”之类的组合，可能读错。来源可以是 ATTACH 很久以前摘下的分片，也可以是写入途中经历了这串 ALTER。
3. 旧结构分片上连续两次改类型，再给它打补丁：查询报错。
4. 跨表 ATTACH FROM / REPLACE / MOVE、备份恢复直接带走旧结构分片，目标表没有源表的转换历史。
5. Wide 分片局部改写时，删除后重加的同名列会带着旧文件。
6. Replicated 库放在辅助 Keeper、表在默认 Keeper：ALTER 整批失败并报错。
7. Replicated 库有多个分片（shard）时，非初始分片 ALTER 重试后可能漏写 `finished`。官方 `DDLWorker` 的问题。
8. 匿名 `FREEZE` 用本机计数，多副本可能撞名；请带 `WITH NAME`。

## 三、和官方不同或不支持的

| 项 | 说明 |
|---|---|
| 事务、STREAM 读、Ordinary 库、临时表、辅助 Keeper、旧建表语法 | 不支持。除 STREAM 外，官方材料也写明 SMT 不支持 |
| 表的盘 | 只能用一个 `s3_with_keeper` 盘 |
| Packed 分片按文件硬链接、整包克隆 | 不支持 |
| Shared Catalog | 没做。表定义仍在各节点本地，新机器要先有建表语句。所以现在是“表的数据无状态”，不是整台机器无状态 |
| 冷热数据预热、跳过冷分片 | 没做，相关设置不起作用 |
| 坏分片自动处置（`shared_merge_tree_max_suspicious_broken_parts*`） | 没做。永久损坏的分片会一直重试加载 |
| `shared_merge_tree_enable_keeper_parts_extra_data = 0` | 没做，只支持开启时的写法 |
| `shared_merge_tree_postpone_next_merge_for_locally_merged_parts_*`、`..._partitions_hint_ratio_...`、`..._update_replica_flags_delay_ms` | 没做 |
| `SYSTEM SYNC REPLICA ... FROM`、`STRICT` | FROM 报错；STRICT 等同 LIGHTWEIGHT |
| 轻量快照 | 没做 |
| 协调合并给变更固定留五分之一名额 | 我们自己定的，官方做法不明 |
| `table_readonly` | 支持。官方两处说法矛盾（`04062` 说能建表，`04357` 说拒绝），按前者 |
| 写入上传后、发布前进程被杀 | S3 上会留下没人清的对象，不影响结果。官方清理工具能不能覆盖，没证据 |

## 四、改过的官方文件

共 40 个官方文件（加 1145 行、删 31 行），另有新增文件 101 个。清单：`git diff --numstat --diff-filter=M a6aeb2cf4 74de939e5`。本稿新增：`MergeTreeDataWriter.{h,cpp}`、`DataPartStorageOnDisk{Full,Packed}.{h,cpp}`、`IDataPartStorage.h`（多个补丁共用一个盘事务），`registerStorageMergeTree.cpp`（拒绝旧语法）。

## 五、验证到什么程度

全部用最终版本（`74de939e5`，第 14 轮），单机、WEKA S3。

| 项 | 结果 |
|---|---|
| 自己的 25 组测试 | 1628 条断言全过，服务器日志 0 条逻辑错误 |
| 官方 stateless，换成 SMT 引擎 | 14828 个：过 13014，失败 1287，跳过 527 |
| 同一批，不换引擎（对照） | 过 14235，失败 278，跳过 315 |
| 审查 | openai、agy 对最终代码都放行 |

1287 个失败的来历：

- 270 个不换引擎也失败（环境原因）。
- 1017 个只在换引擎后失败。其中 985 个在第一轮就失败（清单和分类见 `official-traces/our-smt-only-failures.tsv` 和 `2026-12-19-stateless-official-report.md`）；**这 985 个没有逐个重新归因**，只把和 SMT 相关的 54 个拿 RMT 对照过（50 个 RMT 也失败，3 个是已登记的不支持项，1 个已修好）。
- 32 个第一轮能过、这次没过，全部查过，没有发现新代码造成的问题：WEKA 404（15 个）；官方改写脚本给建表路径加的随机数撞车；官方测试随机注入 Keeper 故障，重试后块号跳号；`04493` 见下。`03710`（超时）重跑通过，原因没查到。

另外两点：

- `04493`：视图正被替换时写入，可能报“表因关闭而只读”。RMT 放在 WEKA 上也一样（600 次写入 15 次，SMT 5 次），放本地盘是 0 次。
- 全量结束时有几条卡住的查询。原因是官方故障点没人关：用例中途失败（如 SMT 不支持事务），后面的查询就停在故障点上。不是死锁。

**没验证的**：多机部署、长时间高负载、性能、WEKA 出故障时的表现。

**没查到原因的**：`step6` 在第 10 轮出现过 1 次“合成 1 个却剩 2 个分片”，之后新旧两版连跑 7 遍和后面各轮都没再出现。
