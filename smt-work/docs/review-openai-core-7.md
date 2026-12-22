# SharedMergeTree 核心设计第七稿复审（2026-12-16）

仅核第 21 节 O6-1、O6-2。**两项均已改对，未发现新的必须改项。**

- **O6-1，TRUNCATE：通过。** 第七稿 L707、1088、1504 已将“哪些分区写范围”和“哪些锁要释放”分开。混合场景仅 N>0 写范围，全部锁含 N=0 一次 `getUnlockOps()` 纳入发布，成功后整个持有者只调一次 `assumeUnlocked()`。全为 0 时正常释放，未知后重发也核全部原锁。符合 `src/Storages/MergeTree/EphemeralLockInZooKeeper.cpp:182–204,220–252` 的批量持有语义。
- **O6-2，UPDATE：通过。** L673–675、710、1087、1505 明确先取 V，确认每个受影响原分区的本地可查询视图已应用至 V 所要求的分区命令边界，再取得计算快照，发布同笔 `Check(V)`。DETACH 在取 V 前提交时，落后副本必须追上或失败；在取 V 后先提交时，版本检查阻止旧补丁发布。这条不依赖 `update_sequential_consistency`。与 `src/Storages/StorageReplicatedMergeTree.cpp:8780–8797` 丢弃旧快照的原则及 `tests/queries/0_stateless/03100_lwu_51_replace_partition_pending_patch.sql:4–8` 防止孤立补丁的目标一致。具体版本绑定是设计推断。

只读静态复审。两项回归场景已列入设计，未运行测试。