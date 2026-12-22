# 第 2 步引擎骨架代码复审（agy，第 6 轮：按 RMT 重做 DROP 与重载 PreActive）

复审对象：`StorageSharedMergeTree.{h,cpp}` 及 `/home/ham/work-clickhouse-smt/docs/2026-12-16-step2-engine-skeleton-report.md` 第十三节，对照 `StorageReplicatedMergeTree.cpp:1085-1106, 1635-1688, 1737-1780`。  
说明：只读审查，未改代码。

---

## 一、与 RMT 一致性及 5 条差别评估

1. **核心协议与 RMT 一致**：
   - `createTableAndReplicaIfNotExist`（`StorageSharedMergeTree.cpp:251-275`）对 `dropped` 残留的抢锁与续清逻辑与 `StorageReplicatedMergeTree.cpp:1085-1106` 逐段一致。
   - `dropReplica`（`:464-524`）先判本副本存在再注销、注销后置 `has_metadata_in_zookeeper = false`、最后副本单笔 `Remove(replicas) + Create(dropped) + Create(dropped/lock, Ephemeral)`，与 `StorageReplicatedMergeTree.cpp:1635-1688` 一致。
   - `removeTableNodesFromZooKeeper`（`:548-585`）删子节点（跳过 `dropped`）及最后一笔带 `check_session_valid=true` 删 `dropped/lock`、`dropped`、表根的 `ZNONODE`/`ZNOTEMPTY` 处理与 `StorageReplicatedMergeTree.cpp:1737-1780` 一致。
2. **5 条差别均必要且合理**：
   - 差别 1–3（最后副本在删节点前按 `path_on_disk` 用 `removeRecursiveWithLimit` 删共享目录、本表 `DROP` 核对 `expected_path_on_disk`、`drop()` 不调 `dropAllData()`）由 SMT 共享存储本质决定，防止非最后副本误删共享数据及中断后丢失目录路径。
   - 差别 4（注销副本单笔 multi 且跳过 `is_active`）符合设计 7.1，保留了对 N3 永假 multi 的修复。
   - 差别 5（无 `is_lost` / zero-copy / `lost_part_count`）对应 SMT 无该类节点。
   - 报告所列两项 RMT 原样残余（异盘续清孤儿交垃圾清理、抢锁丢回包等会话结束）透明合理。

---

## 二、重载 PreActive 核查

- `switchSharedParts`（`StorageSharedMergeTree.cpp:919-942`）：预分配单元素 `DataPartsVector single(1)`，异常时遍历 `to_add` 将所有 `PreActive` 分片撤成临时态再 `transaction.clear()`，覆盖 `addTempPart` 中途失败且清理路径无额外分配。
- `loadSharedPartFromKeeper`（`:977-991`）：Keeper 中记录仍在但加载后本地无覆盖它的 `Active` 分片时抛 `NO_SUCH_DATA_PART`，杜绝静默报成功；记录已不在时返回 `false` 并触发 `parts_updater.trigger()`。

---

## 三、结论

**未引入新问题，无新的必须改项，第 2 步引擎骨架代码可以放行。**
