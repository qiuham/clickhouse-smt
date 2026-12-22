# 结构修正批第 3 轮审查（2026-12-17）

## 结论：放行

本轮修复已解决上一轮唯一必须改：`finishCatchUp()` 现在按计划号清理，`fetches` 中 `plan_id >= 当前计划号` 的已装对象不会被旧计划删除；同名但 czxid 更新时 `acquire()` 返回 Stale，旧计划不替换/不删除新实例。`SharedMergeTreePartsUpdater.cpp:478–505,549–577` 的判断与第 3 步完整 stat/分区实例规则一致。

## 一、逻辑与并发

- `scheduleCatchUp()` 遇 FetchExecutor 满后停止继续交新任务，但仍扫描并切换已装齐分区；返回值只在真正交 fetch/merge 任务时为 true，符合 `BackgroundJobsAssignee::threadFunc()` 的契约。池满排队任务的撤回由 `FetchGuard` 清登记并唤醒，代码路径成立；测试局限已记录，建议后续补可控执行器测试但不阻塞。
- 同步路径和后台路径共用 `fetches` 登记：Loaded 直接复用，Busy 每秒等待，Owner 自己装载；`FetchGuard` 保证加载失败/任务撤销不留下 loading 登记。同步路径在每次等待后检查 `shutdown_called` 与查询取消并抛 `ABORTED`，和 RMT `waitForReplicaToProcessLogEntry` 的退出方式一致。无限等待是本轮明确推断，当前没有新的安全漏洞。
- `switchPartition()` 仍在单分区 `switch_mutex` 下做完整状态核对和整分区切换；已装对象只在切换成功后 `forgetLoaded`，旧计划无法清理新计划对象。分区实例更新时旧计划延期，安全优先。
- `StorageSharedMergeTree::scheduleDataProcessingJob()` 的事件、fetch executor 调度和 merge executor 调度仍在官方 `BackgroundJobsAssignee` 入口；没有重新引入自造线程/执行器。

## 二、官方 Cloud 结构核对

- 第二段已按 RMT 的 `scheduleDataProcessingJob`/`BackgroundJobsAssignee` 使用方式接入；`shared_merge_tree_parts_load_batch_size` 的“同时调度 metadata jobs”含义得到保留。
- `FetchGuard`、Loaded 等状态是为跨后台/同步路径共享所有权的私有实现，不替代官方 FetchesExecutor；目前没有更现成的公开 SMT 类可直接复用，结构可接受。
- 同步激活和 `SYSTEM SYNC REPLICA` 仍在当前调用线程等待完整视图，属于“先完整加载再开放写入”的官方设计要求；并未把同步路径错误地交给后台后立即返回。
- 本轮未改官方文件，也未新增自造官方挂接点；第 1 步盘层未重跑符合本轮未改盘层范围。

## 建议

1. 增加一个可控 FetchExecutor 返回 false/销毁排队 lambda 的单测，直接覆盖 `FetchGuard` 撤销和等待者唤醒；当前只能静态核对。
2. 增加同步等待取消/关停的故障测试；当前代码检查已覆盖分支，报告已如实标明未实测。
3. 保持旧 `_transactions` 路径不迁移的裁定；该分支从未部署，测试环境清理旧节点即可。
