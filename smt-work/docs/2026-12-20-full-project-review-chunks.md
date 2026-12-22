# 全项目审查分块（逐行审）

交办要求同 2026-12-20-full-project-review-brief.md（三方面、条目格式、已登记偏离不重复报）。另加：
- 每块必须逐行通读块内全部文件，不按关键词挑读。报告开头写“已通读：文件 起止行”，如实写；没读完的写明。
- 每个函数至少判断：并发（锁、线程、回调）、异常路径（抛异常后 Keeper/内存/磁盘状态）、Keeper multi 的条件是否充分、和官方痕迹/RMT 的关系。
- 没发现问题的函数不用逐个写，但报告末尾列出“读过且没问题的函数清单”。
- 报告：docs/review-<号>-full-project-chunk-<N>.md。

| 块 | 文件（git diff 6e37833a4 HEAD 新增） | 约行数 |
|---|---|---|
| 1 | src/Storages/StorageSharedMergeTree.cpp、StorageSharedMergeTree.h | 3540 |
| 2 | src/Disks/DiskObjectStorage/MetadataStorages/Keeper/ 下全部文件（MetadataStorageFromKeeper*、MetadataStorageFromKeeperCache*、KeeperBlobManager*、KeeperBlobsList*） | 4850 |
| 3 | SharedMergeTree/SharedMergeTreePartitionCommands.cpp、SharedMergeTreeMutations.{cpp,h}、SharedMergeTreeAlterMutations.cpp、SharedMergeTreeLightweightUpdate.cpp | 3590 |
| 4 | SharedMergeTree/SharedMergeTreePartsUpdater.{cpp,h}、SharedMergeTreePartsUpdateLeader.{cpp,h}、VirtualParts.{cpp,h}、SharedMergeTreeReplicaSet.{cpp,h}、SharedMergeTreeInterserverEndpoints.{cpp,h} | 3800 |
| 5 | SharedMergeTree/SharedMergeTreeSink.{cpp,h}、SharedMergeTreeSinkPatch.cpp、SharedMergeTreeMergeSelectingTask.cpp、SharedMergeTreeMergeMutateTask.{cpp,h}、MergeMutateIntention.{cpp,h}、MergeCoordinator.{cpp,h}、MergeWorker.cpp | 4600 |
| 6 | 其余新增文件（OutdatedPartsQuorumThread、ReduceBlockingPartsTask、SharedMergeTreePartsRemover、SharedMergeTreeRestartingThread、SharedMergeTreeConsistency、PartsKillerThread、garbage cleaner、SharedDatabaseCatalog 等全部剩余 .cpp/.h），加上 32 个官方原有文件中除 Context.cpp、InterpreterCreateQuery.cpp、DataPartStorageOnDiskFull.cpp、InterpreterSystemQuery.cpp、ReadFromMergeTree.cpp、ReadFromObjectStorageStep.cpp、Iceberg/Compaction.cpp、StorageTimeSeries.cpp、registerStorageMergeTree.cpp 以外的 23 个文件的每个 hunk | 约 4000 |
