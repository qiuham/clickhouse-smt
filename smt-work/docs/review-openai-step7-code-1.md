# 第 7 步代码审查（一，2026-12-17）

## 结论：不放行

第 7 步测试大部分通过，但结果未知重发尚未实现，且 DETACH/MOVE/REPLACE 对“源分片不在本机 Active”的处理有确定性错误。S3 超时导致的 fix1 偶发失败不应归入代码结论。

## 必须改

### M1. 分区命令结果未知直接退出，会把可安全重发的命令变成失败并留下未完成状态

`SharedMergeTreePartitionCommands.cpp`：DROP/DETACH PARTITION `:439–449`、TRUNCATE `:522–536`、DROP PART `:599–608`、ATTACH `:720–734`、REPLACE `:833–850`、MOVE `:925–939` 对 hardware/connection 类结果统一抛 Unknown；报告第 2 节明确承认设计 5.6 第 5 条的栅栏后判定和按原 N 重发尚未实现（报告:51,90–94）。

这不是测试缺口，而是设计要求未实现：multi 可能已经发布范围、硬链接和记录后丢回包；直接退出会让客户端认为失败，而后续再次执行可能拿新 N 处理不同的数据。表层必须在主会话栅栏后核同一 `block_numbers/<p>` 实例、`alter_partition_version` 实例/版本、范围记录、原分界锁 czxid+owner；只有明确未提交且原锁仍是自己的那一把才用原 N 同笔重发。无法判定必须保留对象/锁归属并返回 UNKNOWN，不得按普通失败 undo 或取新快照重做。TRUNCATE 要对全部原锁整体判断。

### M2. 源分片未加载到本机时，MOVE/REPLACE 会只建 Keeper 记录而不创建目标目录

`SharedMergeTreePartitionCommands.cpp:314–346` 的 `readSourceParts()` 把 `source.part` 设为本机 Active 分片，若本机没装载则为空。REPLACE `:803–823` 和 MOVE `:889–915` 只有 `if (source_part.part)` 才调用 `addPartHardlinks()`；else 分支只写注释“目标加载对象由记录加载”，但目标新记录的名字已经是新块号/新路径，目标共享盘目录并不存在。第 3 步的 `loadSharedPartObject()` 会按目标 `relative_data_path/new_name` 打开 metadata；源记录的 Keeper 值不能凭空生成目标目录，后续副本只能反复加载失败。

必须按官方 shared-storage 语义直接从 Keeper metadata 读取源目录并在同一盘事务中创建目标硬链接/元数据，或在命令前确保源分片已完整加载；不能把“源记录存在”当作“目标目录已存在”。该路径在多副本执行 MOVE/REPLACE 时是正常情况，不是罕见异常。

### M3. `ReduceBlockingPartsTask` 处理范围内意图时没有明确确保被删除意图的锁后状态与收尾批次一致

`ReduceBlockingPartsTask.cpp:126–149,194–226` 把意图名转为结果名后放入 `intention_names`，直接 Remove 意图；活跃分片进 `outdated_parts`。计划要求“范围内意图一并删、不要进 outdated”，但没有在删除意图前核对意图 czxid、领取副本/代和来源锁后版本；意图可能正在被 worker 接管或提交。虽然整个 child stat 会进 `covered` 的当前快照，提交 multi 会核单个意图版本，但没有把意图关联的所有来源锁状态作为同一范围收尾前提，迟到 worker 会在删除后以自己的旧 state 释放来源或提交，必须确认所有相关意图的版本冲突只会失败且不会解锁/删除新实例。建议按设计 5.5 的意图实例/来源锁协议复用统一 release/范围收尾 helper；不能把意图作为普通记录仅按 name 分类。

## 建议

- `makeDropRange()` 取 `parts/<p>` 与 `block_numbers/<p>` 的实例分别读取；计划/设计要求分区实例取 block_numbers czxid，代码已有这点，但对 `exists` 失败只留下默认 stat，建议显式报错而不是继续构造范围。
- `FREEZE` 复用基类是已裁定方向；Packed 拒绝和目录碰撞已有明确行为，但应补多副本无名 shadow 冲突、WITH NAME 和 UNFREEZE 引用计数测试。
- 两台同时 ATTACH 同一 detached、detached 重名、目录碰撞以及 MOVE/REPLACE 并发写入仍是重要回归缺口；其中 M2 应先补功能，再补竞争测试。
- 空分区自动清理及旧变更隔离留第 8 步可以接受，但第 7 步手动 FORGET 不能在未完成删除范围收尾时删 `parts/<p>`/`block_numbers/<p>`；当前调用 `reducePartition()` 后还应确认无在途意图/锁。

## 官方结构核对

- 删除范围采用 RMT 的 fake drop range、`alter_partition_version`、`EphemeralLocksInAllPartitions` 和 `ActionLocks::ReduceBlockingParts`，结构方向正确。
- `MetadataStorageFromKeeper` 硬链接和 additional requests 的挂接方式正确，但 M2 说明源元数据读取不能依赖本机 Active 对象。
- “结果未知直接报错”不是官方做法：设计 5.6 和 RMT 同类结果恢复要求按原边界核实；这是本步当前最大缺口。
