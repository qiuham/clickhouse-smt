# 第 7 步计划审查（2026-12-17）

范围：`docs/2026-12-17-step7-partition-report.md:5–32`，只读计划审查；未改代码。

## 总结

计划方向基本贴近设计稿和 RMT，但有 4 个必须先收紧的逻辑点：删除范围收尾不能把“删意图/删分片”当普通逐条清理而破坏同一分区边界；多分区 TRUNCATE 必须用 `EphemeralLocksInAllPartitions` 一次锁住全集并一次可见发布；结果未知不能只看 `alter_partition_version` 同实例同版本；FREEZE 不能直接假定基类在共享 Keeper 盘上安全。其余建议按官方痕迹实现。

## 一、逻辑与边界

### 必须改

1. **删除范围与合并/意图/并发写入的顺序要做成一个明确状态机。** 计划 A 说收尾分批删除范围内活跃记录、意图、去重散列，但设计稿 5.6、5.5 已定：范围发布后，范围内意图由收尾删除；提交中的写入/合并必须在其意图/块号锁仍受同一边界保护时失败或被收尾移走。不能先把活跃分片逐条移出，再让迟到 merge/insert 依据部分状态继续；每一步都要核 `parts/<p>` 实例、删除范围记录 czxid、意图/源记录版本与 `alter_partition_version`。热分区不核 `parts` 的 cversion 是对的，但必须核 czxid/version 的必要字段。
2. **TRUNCATE/多分区范围不能按每分区独立发布。** RMT `StorageReplicatedMergeTree.cpp:6835–6854` 的 `EphemeralLocksInAllPartitions` 先读全体分区并在同一 multi 核父 `block_numbers` 版本；设计稿 5.6/7.1 更明确 N=0 空分区也要取得并在最终 multi 一次释放。计划只写“多笔一个 multi”，没有明确全集锁持有和一笔可见发布。应先核全体分区集合版本，再处理所有在途锁，最后一笔同时写所有 N>0 范围、`Set alter_partition_version`、全部锁释放；放不下必须明确失败，不能拆成多笔用户可见发布。
3. **结果未知判定不能只有 `alter_partition_version`。** “同实例同版本=没提交、版本变=未知”不足以区分本次范围已提交后被后续范围/合并移走，或本次未提交但别的命令推进版本。设计稿 5.6 已要求同时核：原表/分区实例、原 `alter_partition_version` 实例和版本、范围记录是否仍存在，以及原分界锁的 czxid/ephemeralOwner；只有全部证明没提交才按原 N 重发。MOVE/DETACH/REPLACE 还必须保存来源记录版本，结果未知不得用新快照重做，防止把之后写入的行搬走。
4. **FREEZE 不能只“照基类试跑”就定案。** `MergeTreeData::freezePartitionsByMatcher`（`MergeTreeData.cpp:11662–11772`）使用本地 `shadow/`、`getDataPartStorage()->freeze` 和 `createAndStoreFreezeMetadata`；SMT `path_on_disk` 是共享 Keeper 元数据盘，所有副本共用。若直接使用基类，必须先证明 shadow 目标在 `s3_with_keeper` 上是共享树中隔离的表外路径、硬链接/refcount 和后续 UNFREEZE 不会让一台副本清掉另一台快照。否则应按官方 SMT 的真实痕迹拒绝/限制 FREEZE，而不是默认共用 shadow。当前“shadow 在共享树、所有副本共用”本身会使不同副本同名 FREEZE 互相影响，需明确命名和锁。

### 建议

- `ReduceBlockingPartsTask` 的收尾批次既要按 Keeper 请求字节/操作数上限，也要保留父范围记录、意图、锁和目录实例核对；遇未知回包必须停本轮重读，不能把 `ZNONODE` 统一当已处理。
- 本地 `to_remove` 应由虚拟分片计划一次计算，并在 `switchSharedParts` 的同一 parts lock 下应用；第一段虚拟状态不完整时第二段不能把本地片判为删除。已有第 3 步 `isSame`/incomplete 规则要复用。
- 空分区清理只能在 `parts/<p>`、`block_numbers/<p>` 的实例和旧变更隔离证据齐全时执行；读不到必要变更条目时保持不清理。自动清理不承诺永不复用，手动 FORGET 才照文档“以后不再使用”。
- FORGET 并发时必须先完成该分区删除范围收尾，再在同一分区节点实例下检查无活跃（含补丁）记录；删 `parts/<p>`、`block_numbers/<p>` 后对父 `block_numbers` 做通知/版本核对，迟到新锁要失败而不是删新实例。

## 二、官方结构与 5 个无痕迹点

### 1. 五种命令共用假分片布局

**找到部分痕迹；同意作为实现推断。** `MergeTreePartInfo::isFakeDropRangePart()`（`MergeTreePartInfo.h:125–129`）、`ReplicatedMergeTreeQueue.cpp:430` 和 RMT 删除范围/REPLACE/MOVE 调用链证明假范围是官方阻塞分片机制；`reduce_blocking_parts_sleep_ms` 文档（`MergeTreeSettings.cpp:1226–1231`、`docs/reference/settings/merge-tree-settings/other.mdx:577–584`）说明 ranges dropped/replaced。没有公开 SMT 私有代码证明五种命令完全共用一个节点布局，但设计稿和外围设置强支持。必须区分 DROP PART/DETACH PART 的单分片语义，不能给所有命令都造假范围。

### 2. 范围记录字段

**找到部分痕迹；同意最小字段，其他字段标推断。** 名称的 `MAX_LEVEL`/`MAX_BLOCK_NUMBER`、`mutation=MAX_BLOCK_NUMBER` 有 `ReplicatedMergeTreeQueue.cpp:430` 和 `isFakeDropRangePart()` 依据；分区、来源记录 czxid、范围实例/移入 zxid 是 SMT 删除链需要的安全字段，但没有公开私有格式。版本化文本可用，解析失败必须保守不删。

### 3. `ReduceBlockingPartsTask` 批大小和大小范围一起删

**找到设置痕迹；不同意把具体批算法说成官方。** `allow_reduce_blocking_parts_task`（`MergeTreeSettings.cpp:1692–1695`、`docs/reference/settings/merge-tree-settings/allow.mdx:78–83`）确认有后台任务；`reduce_blocking_parts_sleep_ms` 确认调度间隔。没有公开类名 `ReduceBlockingPartsTask` 或“大范围连小范围”的完整算法；设计上可先清更小范围，但每个 multi 必须有同一分区实例/范围版本安全核对。类名和批策略标推断。

### 4. FORGET/空分区清理 multi 细节

**找到官方同类语义，但不同意直接照 RMT 的逐步删。** RMT `forgetPartition`（`StorageReplicatedMergeTree.cpp:8458–8476`）只 `tryRemove(block_numbers/<p>)`，并依赖 RMT 自己的分区/队列语义；SMT 还要核 `parts/<p>` 活跃记录、虚拟分片、范围/旧变更和同一实例。计划“先范围收尾再核空、再删两节点”方向同意；具体节点顺序、父版本通知、结果未知规则属于 SMT 推断，必须按上述实例条件实现。官方文档 `docs/reference/statements/alter/partition.mdx:80–86` 只支持手动 FORGET 用于以后不再使用，不证明自动清理可复用。

### 5. FREEZE 共享树 shadow 布局

**无官方 SMT 具体痕迹；不同意默认照基类直接启用。** 官方基类 FREEZE 证据是 `MergeTreeData.cpp:11662–11772` 的本地 shadow/hardlink 流程；没有公开 SharedMergeTree FREEZE 的路径、快照锁或跨副本命名协议。计划必须先找到官方 Cloud 痕迹；找不到则最简安全选择是本步报 `SUPPORT_IS_DISABLED`/暂不实现，不自行规定共享 shadow 布局。不能把“共享盘能写”当成正确性证明。

## 其他计划项

- `getTableSharedID()` 返回 `<表>/path_on_disk`：**不同意称为已找到官方痕迹；同意作为当前推断。** RMT 返回 Keeper 中持久 shared UUID（`StorageReplicatedMergeTree.cpp:10553–10600`），SMT `path_on_disk` 是本项目已确认的共享表目录标识；但应由第 4 步固定成员/实例核对，未读到时不能返回会造成跨表共享的空串。
- `ActionLocks::ReduceBlockingParts = 12`、`allow_reduce_blocking_parts_task`、`reduce_blocking_parts_sleep_ms`：**找到痕迹，同意按官方挂接**。停止只应阻止后台收尾，不应绕过手动分区命令的安全核对；执行 switch/权限接线应放在官方 `InterpreterSystemQuery` CLOUD 挂点。
- `EphemeralLocksInAllPartitions`：**找到痕迹，同意用于 TRUNCATE 等全分区命令**；其构造会核 `block_numbers` 父版本（`EphemeralLockInZooKeeper.cpp:182–216`），不能改成逐分区拿锁。
- DETACH/MOVE/REPLACE 硬链接：RMT `movePartitionToTable`（`StorageReplicatedMergeTree.cpp:9575–9645`）和 `replacePartitionFrom` 提供顺序/来源切点旁证；SMT 盘的硬链接必须和来源记录版本、同一盘事务、目标发布 multi 绑定。来源为空的 `allow_replace_partition_from_empty_source` 有官方设置/测试依据，计划同意。
- 空分区 lifetime/自动清理：设置和文档有直接痕迹（`shared_merge_tree_enable_automatic_empty_partitions_cleanup`、`shared_merge_tree_empty_partition_lifetime`，设计引用的 67 号资料），同意调度，但旧变更隔离不能省。

## 最终意见

计划不是“照 RMT 逐行抄”就够：删除范围、TRUNCATE 全分区锁、结果未知、FREEZE 仍需先把共享树安全边界写成不可违背的协议。5 个无痕迹点中第 1、2、空分区设置/任务有外围痕迹；`ReduceBlockingPartsTask` 具体类名、批算法、FORGET multi 细节和 FREEZE shadow 布局仍是推断。