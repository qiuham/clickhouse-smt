# 第 1 步 Keeper 盘复审（四，2026-12-16）

上轮 O-5 两项已按裁定改对。`MetadataStorageFromKeeper.cpp:1140–1141,1222–1223` 定位成功回包，`KeeperBlobManager.cpp:374–440` 只读传入键对应的批、按批内实际剩余键和 Keeper 时间判定，`:162–179` 跳过未成熟批继续扫。未发现等待或扫描逻辑的新阻塞项。静态复核，未重跑测试。

## 新增必须改：批次索引在分配失败时失去 10 万上限

`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/KeeperBlobManager.cpp:349–371` 先向 `remembered_batches` 插入，再复制键到 `remembered_order`，全部处理完才按队列长度淘汰。若 :359 成功、:361 分配失败，catch 吞掉异常，map 留下一个没有淘汰记录的键。正延迟时未到期的键不会在 :400–427 被忘掉，后台实际删除也不清这个 map；此后即使每次正常淘汰，这个键仍不在 FIFO 中。反复发生可永久突破 `KeeperBlobManager.h:59–60` 的上限。循环中途失败还会跳过本轮全部裁剪。

最小改法：在锁内保证插入和排队成对，逐项限额；发生异常时允许直接清空这份可丢弃的定位缓存（两个容器一起清），保持 `noexcept`，绝不能让已成功的提交报错。修此一处后可放行。
