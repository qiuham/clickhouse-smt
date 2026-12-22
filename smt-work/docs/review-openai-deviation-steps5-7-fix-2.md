# 第 5–7 步整段偏离修正复审（二，2026-12-18）

## 结论：放行

仅核对本轮增量。agy 的 M1–M3 已修复，未发现新的必须改项。

1. **M1：通过。** `SharedMergeTreeServerThread::unregisterTable()` 不再在末表时调用 `stopLocked()`，避免清理线程在自己的 pool worker 内 `pool->wait()`。`Context` 改用 `shared_ptr`，锁内只复制线程对象，解锁后再执行可能阻塞的注销等待，消除了持全局锁等待和交叉死锁。
2. **M2：通过。** `SharedMergeTreePartsRemover` 已完全移除 `smt_insert_fake_hardware_error` 和 `smt_commit_write_zk_fail_after_op`。后台清理不再抢全局 `ONCE` 写提交故障点，写入/分区命令的故障注入语义恢复单一归属。agy 指出我上一轮判断错误：我只核对了故障点名称和“回包丢失”语义，却漏核它是全局 `ONCE`，也漏核后台线程会与 INSERT/分区命令竞争同一个触发权。
3. **M3：通过。** `flushAndPrepareForShutdown()` 现在先停 `restarting_thread` 并等待在途启动，再停 coordinator、取消端点；不会再被并发 `tryStartup()` 重新启动 coordinator 或晚注册端点。析构端点兜底已包在 `try/catch` 内，不会因析构清理异常 `terminate`。
4. **盘层增量：通过。** `listSubtreePostOrder` 已使用盘层路径拼接、服务节点过滤和统一批量读取；这次没有改动普通提交、`_transactions` 或重放协议。第 1 步未重跑可以接受，但应把盘层列目录改动留作后续独立回归；本轮第 5 步分批删除和重启续删已覆盖主要路径。
5. **测试判断：** 第 2–6 步 `112/39/72/57/48`、fix1 `33/33`、第 7 步 `111/111` 全过，`LOGICAL_ERROR` 为 0。第 1 步未重跑不构成本轮阻塞，因为增量只涉及列目录辅助函数。

两方面均通过：逻辑、并发和关停边界已闭合；服务器线程、故障点归属和盘层目录遍历均比上一轮更贴近官方使用方式。第 5–7 步整段偏离修正**放行**。