# 结构修正批第 2 轮审查（2026-12-17）

## 结论：不放行

测试结果可信地覆盖了正常并发、断线、停表和基础切换，但仍有 1 处必须改：后台第二段计划的旧快照可能清掉新一轮已经装好的对象。其余修正方向可接受；旧 `_transactions` 路径按用户裁定不追迁移。

## 一、逻辑漏洞、边界、并发、异常

### M1. 旧 CatchUpPlan 的收尾会删除新分区实例已经装好的 loaded_parts

位置：`src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:469–500`，尤其 `finishCatchUp()` 的 `wanted` 和 `std::erase_if(fetches, ...)`。

并发路径：

1. 后台 `scheduleCatchUp()` 在 round R 取得 plan，partition P 的记录实例为旧 czxid；开始加载旧记录 A。
2. 第一段 `updateVirtualParts()` 同时读到 P 被 FORGET/重建，产生新 czxid；下一次计划为新记录 B，并通过 `acquire()`/fetch executor 将 B 装好，写入 `fetches[name] = {record_czxid=B, loading=false, part=B}`。这一过程不要求旧 R 已结束。
3. 旧 R 继续执行 `finishCatchUp(plan_R, ...)`。`wanted` 只包含 plan_R 中的 `(name, A.czxid)`；对 B 条目，`:493–499` 看到 `loading=false`、不在旧 wanted，且新分区未必在旧 `plan.snapshot.incomplete`，于是 erase。下一轮只能重新装 B，期间已经完成的 fetch 被无声丢弃。

这破坏了“已装对象先放内存、按记录实例等待整分区切换”的修正目标，且旧计划不能清理新实例。清理条件应只删除与本轮计划**同一 `(name, record_czxid)`** 的已装条目；不同 czxid 的条目必须保留，除非当前最新计划明确不再需要它。建议在 `finishCatchUp` 取当前 fetch 条目时比较记录实例，不要只比较名字/旧计划的 wanted 集合。

另外，已装 B 可能被旧 R 的 `switchPartition` 之前的 `fetches` 状态覆盖/替换时，也要以 czxid 为准，不能只按 part name。

## 二、官方结构与自造检查

### 已改对

- 第二段已进入 `StorageSharedMergeTree::scheduleDataProcessingJob()`，调用 `parts_updater.scheduleCatchUp(assignee)`；每个分片通过 `assignee.scheduleFetchTask(ExecutableLambdaAdapter)` 投递，设置 `shared_merge_tree_parts_load_batch_size` 只限制在途登记，符合 RMT `StorageReplicatedMergeTree::scheduleDataProcessingJob:4315–4345`、`BackgroundJobsAssignee.cpp:71–85` 和设置原文“metadata jobs to schedule at once”。
- 第一段 updater 只更新虚拟分片并触发 `background_operations_assignee`；`scheduleDataProcessingJob` 统一记录 `ScheduleDataProcessingJob*` 事件，符合官方 ProfileEvents:1401–1416。
- `catch_up_mutex` 已删除，单分区 `switch_mutex` 保护 `isSame + switchSharedParts`；同步路径等待已有 fetch、后台路径复用 `fetches`/`loaded_parts`，方向与官方 FetchesExecutor 所需的所有权模型一致。
- `background_operations_assignee.finish()` 析构兜底、表级 Keeper 会话入口、程序和系统表文件归位均已按官方结构收口。
- `getMaxPartsCountAndSizeForPartition()` 取虚拟分片最多分区的 count，同时取该同一分区的本地 bytes，仍标推断；没有在 Sink 另造限流概念。

### 建议

1. **同步等待没有总上限**：`catchUpLocally()` 对后台 loading 每秒等待一次。同步激活/SYNC 需要完整视图有官方语义，但“无限每秒重查”是本轮新推断，建议沿 RMT 的 query/`lock_acquire_timeout` 或 `UNFINISHED` 机制给调用方可取消边界；至少让查询取消能打断等待。当前不把它列为必须改，因为用户已确定完整视图优先且 Keeper/任务会最终唤醒。
2. **执行器撤回路径**：测试无法制造排队任务被撤，但 `FetchGuard` 析构会删除 loading 登记并唤醒 `fetch_finished`，语义正确。建议补一个可控的低任务上限/假 executor 测试，覆盖 `scheduleFetchTask` 返回 false 与任务析构。
3. **已装对象清理要继续按记录 czxid 维度审计**：系统表 fetches 只展示 loading，loaded-waiting 仍有登记但这是为了防 outdated 删除，符合设计；不要为减少显示而提前删。

## 四个新无痕迹点

1. **激活/SYNC 仍当前线程装载**：方向同意。官方要求激活前完整视图，RMT 也有同步初始化/重启路径；当前只需修复与后台 fetch 的实例级收尾竞态。
2. **四个私有程序源文件名**：无官方源文件名痕迹，只有 `programs/main.cpp` 的入口/子命令；保持推断可接受。
3. **虚拟分片 count、本地 size**：count 有 `shared_merge_tree_use_too_many_parts_count_from_virtual_parts` 和基类入口依据；Keeper 记录没有 bytes，按同一最大分区取本地 size 是合理推断，同意。
4. **后台对象先内存、整分区切换**：有设计 5.4 直接依据；`loaded_parts` + `switchPartition` 结构正确，但本轮发现的旧计划清理新实例问题必须先修。

## 最终必须改

1. `finishCatchUp()` 清理 `fetches/loaded_parts` 时按 `(part_name, record_czxid)` 绑定本轮计划，不能让旧 CatchUpPlan 删除新分区实例已装好的对象。
