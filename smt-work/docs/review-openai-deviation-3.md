# 偏离清单收口（2026-12-16）

## 1. 结果未知等待上限：同意不加上限

**同意。** 公共 `DiskObjectStorageTransaction::commit()`（`src/Disks/DiskObjectStorage/DiskObjectStorageTransaction.cpp:665–678`）对 `metadata_transaction->commit(NoCommitOptions{})` 的 catch 无条件 `undo()`；`canRollbackBlobs()` 只保护 `tryCommit()`（`:736–752`），不能改变普通 `commit()` 的既有契约。

因此在不改公共文件的前提下，私有盘层不能把普通 `commit()` 的未知结果超时返回给 D：D 随后会删对象，可能删除已提交对象。保持 `waitForTransactionOutcome()` 一直等，沿用服务器现有退出策略，符合当前设计 4.3 第 5 条，也比伪造一个超时“未知返回”安全。这里不再要求额外等待上限；此前报告中“应加上限”的意见撤回。

## 2. `pendingTransactions` 放入 `MetadataStorageFromKeeper` 实例：不同意按当前表述直接采用

**不同意“每个盘实例一份”这一充分性判断；同意不必放进 Context。** 放进 `MetadataStorageFromKeeper`，在生命周期和职责上比 Context 更贴近 `MetadataStorageFromDisk`，可以作为最终方向，但必须保证它按“证明父节点命名空间”唯一，而不是按 C++ 对象或磁盘名各自隔离。

原因：`_transactions/<ServerUUID>/<transaction-id>` 的实际证明路径由 Keeper 根、ServerUUID 和事务 ID 决定；同一进程可能有同根别名、cache/wrapped disk、重载后的多个 metadata 实例，甚至不同连接名指向同一 Keeper/chroot。若每个实例各有 pending 集合，实例 B 的后台清理仍可能删除实例 A 正在等待的证明。

可接受的最简落法：`MetadataStorageFromKeeper` 持有一个按真实证明命名空间（Keeper 域/根/ServerUUID）共享的生命周期对象，并保证同一命名空间只有一个登记/清理 owner；或者在工厂层强制同根实例共享同一 metadata 对象。不是放进 Context 的全局状态，但也不能是每个盘对象完全独立的一份。