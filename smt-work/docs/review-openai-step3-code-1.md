# 第 3 步虚拟分片更新审查（2026-12-16）

## 必须改

### 1. 两段之间只核分区 czxid，旧版本记录仍可被原子切换采用

`SharedMergeTreePartsUpdater.cpp:222–230` 读出一份完整分区后，`catchUpLocally():333–342` 只比较当前分区的 `stat.czxid`。如果同一分区实例在加载元数据期间发生纯 `Set` 或子节点增删，czxid 不变但 `version/cversion/pzxid` 已变，当前检查通过，旧 `to_add/to_remove` 仍会被 `switchSharedParts()` 原子加入/撤出。下一轮虽会纠正，但在此期间本机虚拟分片和实际工作集不一致；若旧状态包含已删除片，可能把已不可见片重新加入本机。

这里必须比较完整四元组（或保存并比较与 `VirtualParts::isUpToDate()` 相同的 stat），不是只比实例 czxid。`VirtualParts.cpp:9–15,17–24` 已有完整状态比较逻辑，直接复用，避免重复概念。此项是“旧拉取不复活”和“读前读后 stat 一致”在两段之间的同一安全边界。

### 2. 本地刚提交保护只按分片名，不按分区实例

`SharedMergeTreePartsUpdater.cpp:277–290,353–362` 的 `local_commits` 键是 part name；本地提交后分区被 FORGET/自动清空再重建，块号从 0 重新开始时，同名 part 可能属于新分区实例。旧的 `local_commits[part_name]` 会拿新分区的 `verified_round` 与旧提交轮次比较，可能错误保留新实例的同名本地片，或在相反的轮次下撤掉不该撤的片。设计 5.2/5.4 明确分区实例由 block_numbers/parts 的 czxid 区分。

保护记录至少带 `(partition_id, partition_czxid, part_name)`；切换和清理时按当前实例匹配，实例变化直接丢弃旧保护并按新虚拟状态重算。

## 建议

- `VirtualParts::removeAbsent()` 每次用 `std::find` 扫列表（`VirtualParts.cpp:45–54`），分区多时为 O(P²)；构造集合或按已排序列表处理。属于规模优化，不改变语义。
- `catchUpLocally()` 先复制完整 `virtual_parts`（`:245`），再逐分区加载；单轮更新期间收到多次 watch 会反复整轮。设计允许本副本直读，但可按设置的分区批次和已知 stat 做更小的重试。
- `system.virtual_parts` 的 `state`、`source_parts`、`assigned_replica`、`mutation_version` 目前按报告明确留空；应保持“当前能力未实现”的文档说明，不把空值解释成没有意图。
- 官方改动 `InterpreterSystemQuery.cpp:914–922,2227–2229` 与 `ASTSystemQuery.h`、`ActionLocks.cpp`、`AccessType.h` 的现有挂点一致；`attachSystemTables.cpp:277–282` 与官方文档列出的两张表一致，范围最小。

## 待定点意见

1. **系统表列**：增加 `partition_version` 有实现用途，但尚未找到官方列定义痕迹；保留并标为本阶段扩展，后续按官方私有列核对，不能据此扩展更多业务字段。
2. **STOP 时第二段继续跑**：设计只明确停第一段；第二段使用已知虚拟状态、不读 Keeper，作为最简单实现可接受。`SYSTEM SYNC REPLICA PULL` 强制第一段、默认同步两段的分法有现有命令语义旁证，但最终同步语义仍待官方实现核实。
3. **outdated 本地保留**：`old_parts_lifetime` 后只删本机内存、不碰共享对象，符合 `SharedMergeTree` 共享存储安全边界；HTTP 确认和 condemned 留第 5 步，接受。
4. **本机提交保护**：官方痕迹只支持“旧状态不能撤掉刚提交片”的必要性，未找到按轮次实现的直接痕迹；当前按 part name 不足，必须升级为带分区 czxid 的保护（见必须改 2）。
5. **ProfileEvents 口径**：只找到官方事件名和设置/指标挂点，未找到每轮还是每分区的明确口径；当前“一轮一次、分区按数”可作占位，但报告和代码应保留推断标记，不把计数当官方精确定义。

结论：官方文件改动依据充分且最小；第 3 步不能以当前实现放行，先修两个 stat/实例一致性问题。