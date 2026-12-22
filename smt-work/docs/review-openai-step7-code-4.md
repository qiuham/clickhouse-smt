# 第 7 步代码审查（四，2026-12-17）

审查范围：仅核对第 3 轮后的增量；对照第 5 节、agy 第 3 轮报告和本方第 3 轮报告。结论：**放行**。

1. `createDirectoryRecursive()` 现在只记顶层递归操作，内部 `createDirectory()` 临时关闭日志；正常和异常都恢复 `replaying`，重放日志不再重复。方法覆盖和状态清空无新增遗漏。
2. `ZBADVERSION` 退避已移到 `replayOperations()` 前，先等待再读取 Keeper，避免刚读出的版本在退避期间变旧。
3. `reduceRange()` 重读发现迟到分片/意图后改为当轮 `continue`，同步 `FORGET` 会继续收尾，不会提前返回造成误报；安全性仍由先锁后 parts、实例 Check 保证。
4. `forgetPartition` 的 `tryMulti` 并发 `ZNONODE` 已映射为 `CANNOT_FORGET_PARTITION`，与 RMT 对齐。
5. M1 的重放仍只限 `NoCommitOptions + ZBADVERSION`，不触碰带 `additional_requests`、`tryCommit` 或官方 `DiskObjectStorageTransaction.cpp`；`_transactions` 每轮新编号、旧轮结束和硬件结果等待边界保持正确。
6. 递归创建无法稳定造出专门的 `ZBADVERSION`，理由成立：现有入口走 `tryCommit`，两个 disks CLI 会撞会话节点而非 CAS；并发 FREEZE 已覆盖同一 `replayOperations()` 路径。测试结果充分：第 1 步 delay0 2、disk 33、freeze 4、sessmoved 6、review1 23、stateless 两边各 155 且 Keeper 盘失败 0；第 2–7 步 112/39/72/58/48/105、fix1 33 全过，`LOGICAL_ERROR` 0。
7. S1（超大分区 `exists/stat` 分批）仍是性能待做，不挡本轮；S3/S4/S8、OS4、无官方痕迹的 detach failpoint 继续按前轮结论处理。

两方面核对均无必须改项：逻辑、并发、结果未知和锁实例边界通过；私有盘层重放、官方 `DetachedPartInfo`、RMT 锁释放和 Cloud 设置接线均未发现新增偏离。第 7 步第 4 轮放行。