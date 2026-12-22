# 第 10 步代码审查（三，2026-12-18）

审查范围：仅核对第 2 轮后的增量；对照第七节、openai 第 2 轮报告和 agy 第 2 轮报告。结论：**放行**。

1. **一致读块号边界：通过。** `readMaxBlockNumbersFromKeeper()` 已用 `-1` 区分空分区和合法块号 0，非 `ZNONODE` 错误会抛出；read 路径与已有 `PartitionIdToMaxBlock` 取最小值后传给读取器，覆盖单批 `all_0_0_0` 和后写行边界。
2. **OPTIMIZE：通过。** 无 `PARTITION`/无 `FINAL` 路径已避免重复执行并仍进入 `alter_sync=2/3` 远端等待；FINAL 同步前刷新本地视图。
3. **RESTART：通过。** `restart_mutex` 串行化后台 `run()` 与强制 restart，检查 `need_stop`，失败后快速 schedule retry；generation 等待、只读状态和关停边界已闭合。
4. **远端等待与变更降级：通过当前裁定。** endpoint 已逐分区检查水位、分区消失和加载状态；客户端处理成员 generation、失活超时、取消、关停和退避。跨副本 mutation 失败传播仍只返回 READY/WAITING，但第七节已明确记录为【推断】降级合同：2/3 只保证共享完成条件与目标副本可见，远端执行失败只能通过失活 `UNFINISHED` 或查询超时暴露；没有把它说成完整 RMT 失败传播，因此本轮可接受。
5. **测试依据：** 第 2–10 步及 fix1 `112/39/72/57/48/111/79/33/36/14` 全过，`LOGICAL_ERROR=0`；step10 14/14，新增单批一致读和无 FINAL OPTIMIZE。未覆盖的失活、只读、故障点和空表 ALTER 保留为后续边界测试。
6. **官方接续：** `PartitionIdToMaxBlock`、RMT 等待/失活语义、PAUSEABLE_ONCE 故障点、OPTIMIZE 路径、RESTART Cloud 分派和 WAIT 生命周期均已接续；远端 HTTP 属于已标注的私有补足，没有发现新增自造偏离。

本轮未发现新的逻辑、并发或官方对齐阻塞项。第 10 步第 3 轮**放行**。