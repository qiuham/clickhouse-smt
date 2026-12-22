# 第 2 步引擎骨架代码复审（agy，第 5 轮：openai 第 4 轮 4 处改动）

复审对象：`StorageSharedMergeTree.cpp`、`SharedMergeTreeSink.cpp` 及 `/home/ham/work-clickhouse-smt/docs/2026-12-16-step2-engine-skeleton-report.md` 第十二节。  
说明：只读审查，未改代码。

---

## 一、4 处改动核查

1. **DROP 完成标记崩溃窗口（`StorageSharedMergeTree.cpp:510-511, 587-620`）**：**无问题**。`dropped` 记录共享盘的 Keeper 根命名空间（表已限定默认 Keeper，路径即唯一标识共享盘）；续清者与原盘命名空间一致时，目录不存在即视为已删并继续清 `path_on_disk` 与表节点，异盘仍保守报错保留 `path_on_disk`。
2. **CREATE 接管令牌（`StorageSharedMergeTree.cpp:533-553`）**：**无问题**。令牌改为 `ServerUUID + "|" + zookeeper_path`，配合 `stat.ephemeralOwner == zookeeper->getClientID()`，允许同服务器后续重试对象认回本会话持有的锁，且不与他机或旧会话混淆。
3. **块号锁路径复制与释放诊断隔离（`SharedMergeTreeSink.cpp:601-606`、`StorageSharedMergeTree.cpp:669-679`）**：**无问题**。局部锁先完成 `lock.getPath()` 复制，再无抛出移动交接给 `state`；`tryReleaseBlockNumberLock` 异常日志隔离，不影响入待释队列。
4. **已发布片重载与 PreActive 清理（`StorageSharedMergeTree.cpp:972-1002, 1046-1048`）**：**无问题**。`added.reserve(to_add.size())` 避免记录阶段扩容失败，`loadSharedPartFromKeeper` 按 `getActiveContainingPart(part_info) != nullptr` 判定可见性并触发更新。*(非阻塞小注：`L990` `catch` 中仍新构了 `precommitted` vector，若改对 `added` 原地 `std::erase_if` 可连该次分配也省去。)*

---

## 二、结论

**未引入新问题，无必须改项，第 2 步引擎骨架代码仍可放行。**
