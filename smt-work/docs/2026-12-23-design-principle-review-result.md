# 整体设计原理审查：两家意见合并和核实（2026-12-23，北京时间）

代码 `main` = `5b642f227`，还没改。依据：`review-openai-design-principle-1.md`、`review-agy-design-principle-1.md`，加我对代码的核对。只读代码，没有压测，没有复现。

总判断：两家都认为整体骨架是官方 SMT，不是换了存储的 RMT。openai 报架构级 1 条，agy 报 3 条。

## 要改

| # | 问题 | 代码 | 改法 |
|---|---|---|---|
| 1 | 跟随副本每轮更新都强制重读全体副本，请求量按副本数平方涨；每次重读还给每个 `is_active` 挂一个新回调，旧的等节点变化或会话断开才清 | `SharedMergeTreePartsUpdateLeader.cpp:313`；`SharedMergeTreeReplicaSet.cpp` 的 `read()`；`ZooKeeperImpl.cpp:1341-1367`（回调按指针去重，超过 1 万告警） | `findLeader` 用已有缓存；选中的 leader 本来就有代号核对。回调改成每个会话复用。其它强制重读处一起查 |
| 2 | F9：写入途中表结构变了就报错 | `SharedMergeTreeSink.cpp:731,880` | 见下 |
| 3 | 轻量更新先逐个提交盘，再用另一个 multi 发布；中间进程死掉会留下没人清的文件记录和对象（不影响查询结果）。和设计 5.9 第 5 条、官方单 multi 提交不同。第 9 步时按 agy 的“方案 A”做的 | `SharedMergeTreeSinkPatch.cpp:159` | 多个补丁和表记录并进一个盘事务 |
| 4 | 清理线程每台副本都先读全部内容；截断变更、清理补丁没有分工 | `OutdatedPartsQuorumThread.cpp:327-388,435` | 先分工再读；截断和清补丁只由 leader 做 |
| 5 | 等其它副本可见是串行问，和设计 5.7 的“并发”不同 | `SharedMergeTreeConsistency.cpp:188-257` | 有上限的并发 |
| 6 | 官方测试写明 SMT 不支持 STOP CLEANUP、停不了 FETCHES，且带 `table_readonly` 能建表；我们三处相反 | `StorageSharedMergeTree.cpp:236,2160,2169`；`02491`、`01013`、`04062` 的标签说明 | 照官方改 |

### 第 2 条（F9）
- F9 导致失败的 5 个官方测试都没有 `no-shared-merge-tree` 标签。推断官方 SMT 能通过，即官方不报这个错。这不是官方源码证据。
- 两家分歧：openai 认为保留合理、官方是否这样证据不足；agy 认为应去掉。我同意应改，但不用 agy 的做法：只把版本写进块号锁，仍有“截断先扫锁、写入后拿锁”的空档。
- 方向：平时照旧；发现结构已前进时不报错，照 `ATTACH` 旧结构分片的现有保护发布：同一个 multi 更新 `alter_partition_version`，并核对所需 ALTER 条目还在（`SharedMergeTreePartitionCommands.cpp:755-815`）。
- 还缺一点：条目若在核对前已被截断，`ATTACH` 现在发现不了；INSERT 要能发现，只在这种少见情况报错。
- 轻量更新是否同样放开，要单独论证。

## 不改或只登记
- 离线副本挡住 ALTER 记录截断（两家都报）：属实。它和 F9 的安全性相连，随第 2 条一起重新论证，不能单独放宽。
- agy“备份没过滤已完成变更”：不成立，RMT 同样不过滤（`StorageReplicatedMergeTree.cpp:11938-11952`）。
- agy“FREEZE 用本地计数”：是官方基线原有代码，登记匿名 FREEZE 多副本可能撞名。
- agy“删 mutations_pointer”：保留，第三方日志里官方有这个节点。
- 表定义不在 Keeper（没有 Shared Catalog）：属库层，登记；不能称为整套计算节点无状态。
- STRICT、FROM、`postpone_next_merge_*` 等未实现的设置：补进总账。
- agy 说的盘层和表层耦合、内存元数据传输方式：没逐项核，先登记。
