# 第 3 步虚拟分片更新代码复审（agy，第 2 轮）

复审对象：`VirtualParts.{h,cpp}`、`SharedMergeTreePartsUpdater.{h,cpp}`、`SharedMergeTreeSink.cpp`、`StorageSharedMergeTree.cpp` 及 `/home/ham/work-clickhouse-smt/docs/2026-12-16-step3-virtual-parts-report.md` 第六节。  
说明：只读审查，未改代码。

---

## 一、第 1 轮意见（agy M1–M4、openai 1–2、第 2 步 `drop()`）逐条核查

| 来源 | 状态 | 核实位置与说明 |
|---|---|---|
| agy M1（`exists` 分批、非 `ZNONODE` 抛出、显式 `from_cache`） | **已改对** | `SharedMergeTreePartsUpdater.cpp:229-262` |
| agy M2（`incomplete` 标志、`force` 最多 10 轮循环否则报 `UNFINISHED`） | **已改对** | `SharedMergeTreePartsUpdater.cpp:169-204, 328-332` |
| agy M3、openai 2（本机提交保护绑 `partition_czxid`、先登记后 `commit`、清理泄漏） | **主体已改对，但新引入两处顺序缺陷** | 拆锁与 `setListingRound` 时点引入 **N1**；`partition_czxid` 检查顺序引入 **N2** |
| agy M4、openai 1（拆 `update_mutex`/`catch_up_mutex`、四元组 `isSame`、按分区隔离加载失败） | **已改对** | `SharedMergeTreePartsUpdater.cpp:174, 191, 195, 366-418`、`VirtualParts.cpp:82-95` |
| agy 第 2 步建议（只读表 `drop()` 不建目录、不比结构） | **已改对** | `StorageSharedMergeTree.cpp:806-826` |
| agy S2（`removeAbsent` 改 `unordered_set`） | **已改对** | `VirtualParts.cpp:49-58` |

---

## 二、新引入的必须改（2 项）

### N1. `SharedMergeTreePartsUpdater.cpp:223-282` & `VirtualParts.cpp:47-95`：`setListingRound` 早于新分区标记 `incomplete`，并发二段或中途异常会误撤新分区刚提交的活分片
- **问题链路**：
  1. 本副本向尚不在 `virtual_parts` 的新分区 `p` 提交分片 `p_0_0_0`，`local_commits["p_0_0_0"]` 记为 `round = 1`。
  2. 第 2 轮 `updateVirtualParts()`（`round = 2`）在 `L223` 列出 `partitions = {"p"}`，随即在 `L225` 调 `virtual_parts.setListingRound(2)`——此时 `p` 既还没进入 `virtual_parts.partitions`，也还没被加入 `virtual_parts.incomplete`。
  3. 由于一、二两段现已拆锁（`update_mutex` 与 `catch_up_mutex` 可并发），若此时另一个线程正在执行 `catchUpLocally()`——或者 `L235 exists` / `L269 readPartition` 抛临时 Keeper 异常中断本轮——`catchUpLocally()` 拿到的快照满足：`p` 不在 `partitions`、`p` 不在 `incomplete`、`listing_round (2) > commit.round (1)`。
  4. 结果 `isLocalCommitProtected()`（`L290-292`）返回 `false`，`virtual_parts.isSame("p", nullptr)`（`VirtualParts.cpp:88-89`）返回 `true`，`switchSharedParts({}, {p_0_0_0})` **直接把刚提交的活分片撤成 `Outdated`**。
- **改法**：
  1. 把 `removeAbsent` + “把 `listed_partitions` 中尚不在 `partitions` 的新分区加入 `incomplete`” + `setListingRound(round)` 合并为 `VirtualParts` 同一把 `mutex` 锁下的原子操作。这样新分区在被读完前始终处于 `incomplete`，既防并发二段，也防本轮异常中断。
  2. 同步把 `markVerified` + `setIncomplete(false)` 和 `apply` + `setIncomplete(false)` 各自合进同一把 `mutex` 锁内。

### N2. `SharedMergeTreeSink.cpp:641-645, 690-696, 820-825`：`partition_czxid` 核对位置排在 `Create` 和 `renameTo` 之后，分区被删时无法触发重试/重写
- **问题 1（`L691` 排在 `L695` 前）**：发布 multi 先放 `ops[0] = Create(parts/<p>/<part>)`，再放 `ops[1] = CheckStat(parts/<p>, partition_czxid)`。当 `parts/<p>` 已被删且尚未重建时，`ops[0]` 先报 `ZNONODE`，`failed_additional_idx == 0 != partition_check_idx`，绕过 `L820 state.need_rewrite = true`，直接落到 `L832` 以 `UNEXPECTED_ZOOKEEPER_ERROR` 报错失败。
- **问题 2（`L642-645` 排在 `L627 renameTo` 后）**：`L643` 查不到 `parts/<p>` 时直接抛 `KeeperException(ZNONODE)`（非硬件错误，`ZooKeeperRetriesControl` 立即外抛中止插入，不做重建分区重试）。
- **改法**：
  1. 在发布 multi 中把 `CheckStat(partition_path, -1, state.partition_czxid)` 放到 `Create(partition_path / part->name, ...)` **之前**，使分区被删（`ZNONODE`）和被重建（`ZBADVERSION`）都命中 `partition_check_idx` 走 `Rewrite`。
  2. 把 `L642-645` 读 `parts/<p>` stat 移到 `L627 part->renameTo(...)` **之前**：若 `!exists`，`part->setName(temporary_part_name)` + `release_lock()` + `continue` 直接重走 `allocateBlockNumber` 重建分区，甚至无需重写分片。

*(非阻塞小注：`SharedMergeTreePartsUpdater.cpp:261` `if (changed.empty() && complete)` 再计 `FullyCached` 更精确。)*
