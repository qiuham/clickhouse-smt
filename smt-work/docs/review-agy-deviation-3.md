# 第 0–4 步偏离清单最终两点确认

1. **等待上限：同意。**
   - 官方 `DiskObjectStorageTransaction.cpp:665-678` 普通 `commit()` 是 `catch (...) { undo(); throw; }` 无条件撤对象。在不改该官方文件的前提下，“可能已提交”时超时抛错会直接删除已提交对象（丢数据），假报成功会静默丢写；因此不能套用 `waitBlobRemoval` 的 100 轮上限，裁定保持一直等完全正确。

2. **`pendingTransactions` 归属：有条件同意放进 `MetadataStorageFromKeeper` 实例（必须同步隔离证明路径，否则不同意直接搬入）。**
   - **直接搬入的隐患**：当前证明父路径是 `<prefix>/_transactions/<ServerUUID>/`，同进程内挂同一前缀的多个盘实例（别名盘、SQL 自定义 `disk(type='s3_with_keeper', ...)`）共用它。如果 `pending_transactions` 变成每实例一份而路径不变，盘 B 的后台清理看不到盘 A 正在等的 `txn_id`，超龄后删掉盘 A 的证明，会导致盘 A 误判“未提交”并 `undo()` 删掉已提交对象（这也是 `MetadataStorageFromKeeper.cpp:85-87` 与设计 4.3 原先做进程级共享的原因）。
   - **推荐改法（同意放进实例）**：`pending_transactions` 放进 `MetadataStorageFromKeeper` 实例，同时把父路径细化为 `<prefix>/_transactions/<ServerUUID>/<盘名编码>/`。
     - `DiskSelector.cpp:178-180` 重载配置复用同一盘实例，`DiskObjectStorageCache` 共用同一 `MetadataStorageFromKeeper` 指针，重启后同名盘仍可清本盘上一进程遗留；同进程不同盘名互不误删，且彻底去掉静态单例也不污染 `Context`。
     - 唯一边界：停用某盘后在仍有挂起 `commit()` 时立刻用同一盘名重建新盘（极罕见，视为配置禁忌即可）。
   - **备选**：若坚持不改 `<prefix>/_transactions/<ServerUUID>/` 路径，则仍需跨实例共享，此时放 `Context`（而非 `.cpp` 静态单例）。
