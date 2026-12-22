# SharedMergeTree 第五轮代码审查（清理吞吐优化）

**总体结论：无必须改。** 4 项改动安全性成立、异步 future 异常处理无内存/生命周期风险、重调度条件不会陷入空转；有 3 条可进一步优化的性能与隔离性建议。

审查范围（只读）：
- `src/Storages/SharedMergeTree/SharedMergeTreeCleanup.cpp`（`cleanupTask`、`condemnOutdatedParts`、`killCondemnedParts`）
- `src/Storages/SharedMergeTree/SharedMergeTreeSync.cpp`（`syncTask`）
- `src/Storages/StorageSharedMergeTree.h`
- 对照官方源码：`src/Common/ZooKeeper/ZooKeeper.cpp`（`asyncTryMultiNoThrow`、`KeeperMultiException::check`）、`src/IO/S3/deleteFileFromS3.cpp`（`deleteFilesFromS3`）、`src/Storages/SharedMergeTree/SharedObjectRemover.cpp`

---

## 一、必须改

**无必须改。**

---

## 二、重点核查：无问题项

### 1. 安全性：三阶段不变量与对象删除顺序
- **`condemnOutdatedParts`**（`SharedMergeTreeCleanup.cpp:409-435`）：每个块仍是独立的原子事务 `multi(remove(pins/{id}), remove(outdated/{id}, version), create(condemned/{id}))`。同一批内各块 `part_id` 互不相同、节点路径无交叠，由串行改为 `asyncTryMultiNoThrow` 并发流水线不改变单块事务的原子性与顺序语义。
- **`killCondemnedParts`**（`SharedMergeTreeCleanup.cpp:482-578`）：
  - 仅筛选 `condemned/{id}` 存在且 `now_ms - ctime >= kill_delay_ms` 的块（`:489`）；
  - 逐个解析 manifest 并校验 `manifest.part_id == part_id` 及 `manifest.storage == storage_identity`（`:515-526`），坏清单与跨存储清单不入 `usable`、其对象不入 `objects`；
  - 仅在 `SharedObjectRemover::remove(*disk, objects)` 完整无异常返回后（`:542`），才发起 `multi(remove(condemned/{id}, version), remove(manifests/{id}, version))`（`:552-559`）。对象绝不会在进入 `condemned` 并满 `kill_delay_ms` 前被删，清单绝不会在对象确认删完前被删。

### 2. 整批删除部分失败的后果
- 核对官方 `S3ObjectStorage::removeObjectsIfExist` -> `deleteFilesFromS3(..., if_exists = true)`（`src/IO/S3/deleteFileFromS3.cpp:174-235`）：
  - 批量 `DeleteObjects` 返回 HTTP 200 但 `Errors` 非空时，`NotFound`/`NoSuchKey` 被忽略，**其余任何错误都会构造 `S3Exception` 并在 `:233` 抛出**；
  - HTTP 级错误同样抛出。
- `SharedMergeTreeCleanup.cpp:540-548` 捕获异常后 `continue` 跳过整批的 Keeper 删除，整批块的 `condemned/{id}` 与 `manifests/{id}` 完整保留；下轮重试时，已删对象在 `if_exists = true` 下幂等跳过，未删对象被补删。**不会产生孤儿对象，也不会误删活对象。**

### 3. 两个服务同时当清理者的极端情况
- 例如旧清理 leader 刚失联但本轮尚未结束、新 leader 已抢到 `cleanup_leader`：
  - `condemnOutdatedParts`：双方对同一 `part_id` 的 `multi` 含 `remove(outdated/{id}, outdated_version)` 和 `create(condemned/{id})`，只有一方成功，另一方收到 `ZNONODE`/`ZBADVERSION`/`ZNODEEXISTS` 后在 `:430-432` 安全跳过。
  - `killCondemnedParts`：双方操作的均为已满 `kill_delay_ms` 的不可变 `condemned` 块，S3 重复删除幂等；随后清理 Keeper 记录的 `multi` 带版本校验，只有一方 `ZOK`，另一方收到 `ZNONODE`/`ZBADVERSION` 在 `:574-575` 安全跳过。

### 4. 异步 `future` 在中途抛异常时的行为
- 核对官方 `ZooKeeper::asyncTryMultiNoThrow`（`src/Common/ZooKeeper/ZooKeeper.cpp:1847-1859`）：
  - 内部创建 `std::make_shared<std::promise<Coordination::MultiResponse>>()`，回调按值捕获该 `shared_ptr`，不引用调用方局部变量（`batch_ops`、`futures`）；
  - `impl->multi(ops, callback)` 在返回 `future` 前已完成请求入队；
  - `std::future` 析构不会阻塞（非 `std::async`）。
- 核对 `KeeperMultiException::check`（`ZooKeeper.cpp:2045-2054`）：当 `response.error` 为硬件错误（`ZCONNECTIONLOSS`/`ZSESSIONEXPIRED` 等，`response.responses` 为空）时直接 `throw KeeperException(exception_code)`，不会访问空的 `responses`。
- 因此若在 `:417-435` 或 `:561-578` 取结果循环中途抛出异常，剩余未 `.get()` 的 `futures` 随栈展开安全释放，后台线程完成回调后释放 `promise`，**无悬垂引用、无阻塞死锁、无资源泄漏**。发送循环中途若抛出，前序已入队请求即便在 Keeper 落地也无副作用，下轮清理会看到最新状态。
- 另核对 `ZooKeeperWithFaultInjection.cpp:451` 注释：此处 `multi` 均不涉及创建临时节点，不受其限制。

### 5. 重调度（`more_work`）是否会空转
- `condemnOutdatedParts` 返回 `num_examined >= max_parts && num_condemned > 0`（`:440`）；`killCondemnedParts` 返回 `num_ready >= max_parts && num_killed > 0`（`:587`）。
- 以下常见停滞场景均返回 `false`，回退到 `cleanup_delay_period + random`，**不会 1 秒空转**：
  - 所有 `outdated` 仍被 pin 住或未满 `old_parts_lifetime`（`num_condemned == 0`）；
  - 所有 `condemned` 未满 `kill_delay_ms`、清单损坏或 S3 持续失败（`num_killed == 0`）；
  - Keeper 报错抛异常被 `run(...)` 捕获（`more_work` 保持 `false`）。
- 仅在待清理总数恰好等于 `max_parts` 且全部成功时，会在 1 秒后多跑 1 轮并立刻发现空闲退出，代价可忽略。

---

## 三、建议

### 1. `more_work == true` 按 1 秒重调度时，避免每秒重复跑全量本地目录扫描与 `clearOldBlocks`
- **位置**：`SharedMergeTreeCleanup.cpp:121-149`
- **问题**：高写入积压期间 `more_work` 持续为 `true`，整个 `cleanupTask()` 每 1 秒重跑一次。这会导致 `clearOldTemporaryDirectories` + `clearLeftoverPartDirectories` 每秒对数据目录做**两次全量目录遍历与 `stat`**，同时 `clearOldBlocks` 每秒执行 `getChildren(/blocks)` 与 `block_number` 版本检查（和高频写入竞争），带来额外本地 I/O 与 Keeper 压力。
- **建议**：在 `StorageSharedMergeTree` 记录上次完整清理的时间戳（或区分 `full_cleanup_due`），当因 `more_work` 触发 1 秒快追且距上次完整清理不足 `cleanup_delay_period` 时，仅执行 `condemnOutdatedParts` / `killCondemnedParts`（以及轻量的 `clearOldLocalParts`），其余步骤仍按 `cleanup_delay_period` 节奏执行。

### 2. `killCondemnedParts` 整批合并删除可按“对象总数上限”切分子批，降低宽表部分失败与单毒键放大效应
- **位置**：`SharedMergeTreeCleanup.cpp:504-559`
- **问题**：对 Compact 块（每块约 2–5 个对象），100 块合并为 1 次 S3 `DeleteObjects` 非常高效；但对列较多的 Wide 块（每块 100+ 对象），100 块会积攒上万个对象（需 10+ 次串行 S3 `DeleteObjects` 请求）。一旦靠后的 S3 分片偶发失败，或批内存在单个持续报错的对象键，整批 100 块都无法推进，下轮还会重复向 S3 重发前面已删掉的数千个键。
- **建议**：在组装 `usable` / `objects` 时同时设一个对象数软上限（如 1000 个对象，对应 S3 单次 `DeleteObjects` 上限），达到即提交这一子批的对象删除与 Keeper 异步删除，再继续下一子批。这样既保持 S3 满批吞吐，又缩小部分失败重做半径；若后续遇到单个持续失败键，也可在失败时回退为逐块删以隔离毒键。

### 3. 细节打磨
- **`reserve` 容器**：`SharedMergeTreeCleanup.cpp:389-390` 与 `:550-551` 的 `batch_ops`、`futures` 可先按 `candidates.size()` / `usable.size()` `reserve`，减少循环中内存重分配。
- **`syncTask` debug 日志频率**：`SharedMergeTreeSync.cpp:193` 的 `LOG_DEBUG(log, "Sync round took {} ms", ...)` 在持续高频写入（每秒数十次 watch 触发）时输出较密，规模测试排查完后可考虑调为 `LOG_TRACE` 或仅在耗时超过阈值时打 `LOG_DEBUG`。


---

## 复核（针对第五轮修改与 `NO_SUCH_BUCKET` 取舍）

**总体结论：无必须改。** 3 项代码修改均准确无误；对 `NO_SUCH_BUCKET` 暂不改官方接口、记为已知限制的取舍合理，同意该方案。

### 一、必须改

**无必须改。**

### 二、核查无问题项

1. **`runIndependentMultis`**（`SharedMergeTreeCleanup.cpp:88-121`、`:466-470`、`:616-619`）：
   - 批量 `asyncTryMultiNoThrow` 后全部 `.get()` 收齐再重抛第一个非预期错误，逻辑清晰；`batch_ops` 为空时直接返回 0；预期竞争错误集合（转待删含 `ZNOTEMPTY`/`ZBADVERSION`/`ZNONODE`/`ZNODEEXISTS`，真删含 `ZNONODE`/`ZBADVERSION`）与原实现完全一致。
2. **`killCondemnedParts` 整批失败退回逐块删**（`SharedMergeTreeCleanup.cpp:540-619`）：
   - `usable` 与 `objects_of_part` 一一对应；整批成功则 `deleted = usable`，失败则逐块调 `SharedObjectRemover::remove(*disk, objects_of_part[k])`，只把成功删完对象的块加入 `deleted` 并进入 `runIndependentMultis` 撤记录。单个异常键或单块失败不会拖垮同批其余块，也不会在对象未删完时撤除其清单。
3. **`cleanupTask` 快追节流与 `full_cleanup_requested`**（`SharedMergeTreeCleanup.cpp:159-186`、`SharedMergeTreeSync.cpp:805-807`、`StorageSharedMergeTree.h:664-666`）：
   - `full_run` 在首次运行（`last_full_cleanup_time == 0`）、满 `cleanup_delay_period` 或收到 `full_cleanup_requested` 时为 `true`，快追轮仅跑 `clearOldLocalParts` + `condemnOutdatedParts` + `killCondemnedParts`，既避免了 1 秒一次的全量目录扫描与 `/blocks` 竞争，又保证满周期必跑完整轮、处理完删除标记后会立即触发一次完整轮。`last_full_cleanup_time` 仅在 `cleanupTask` 单任务内访问，`full_cleanup_requested` 为原子变量，无并发问题。

### 三、对 `NO_SUCH_BUCKET` 取舍的意见

**同意本版不改官方对象存储接口、记为已知限制并交后续孤儿对象扫描回收的决定：**
- **无数据安全风险**：`killCondemnedParts` 处理的均是已满 `kill_delay_ms`、无任何活引用和占用的 `condemned` 块，即便在极端异常下网关误报 `NoSuchBucket` 导致 `S3::isNotFoundError`（`src/IO/S3/getObjectInfo.cpp:90-94`）静默放行并撤掉清单，后果仅是产生孤儿对象，不会丢数据或误删活块。
- **触发面极窄**：正常 S3 故障（限流 503、服务端 500、超时、鉴权失败等）均不在 `isNotFoundError` 内，会正常抛异常重试；`NoSuchBucket` 仅会在桶被误删或存储网关/配置异常时出现。
- **符合最小侵入原则且后续可闭环**：无需为该边界情况修改 26.8 官方 `IObjectStorage` / `deleteFileFromS3` 公共层；后续引入按桶前缀扫描的孤儿对象 GC（本就需要兜底崩溃遗留的私有对象）即可统一回收。
- 记录已知限制时，建议顺带注明：所有走 `SharedObjectRemover::remove` -> `removeObjectsIfExist` 的路径（`killCondemnedParts`、删表 `removeObjectsOfAllParts`、`finishPendingCommit`）共用该特性。

### 四、建议（小改进）

1. **`killCondemnedParts` 逐块退回循环内检查 `shutdown_called`**（`SharedMergeTreeCleanup.cpp:591`）：
   - 若 S3 整体不可用（如网络断开导致单次删除超时），整批失败后退回逐块删会连续串行发起最多 100 次 S3 请求，可能拖慢 `DROP TABLE` 或停机时 `cleanup_task->deactivate()` 的等待时间。建议在 `for (size_t k = 0; k < usable.size(); ++k)` 开头加 `if (shutdown_called) break;`。
2. **`runIndependentMultis` 抛异常时已成功块的统计指标**（`SharedMergeTreeCleanup.cpp:107-119`、`:469-470`、`:618-619`）：
   - 当批次部分 `ZOK`、部分遇到意外错误时，`runIndependentMultis` 会在 `:119` 重抛异常，导致已成功的 `num_succeeded` 没机会计入 `SharedMergeTreeMergePartsMovedToCondemned` / `SharedMergeTreeCondemnedPartsRemoved`（与 `:87` 注释 “so that the progress is counted” 略有出入）。可将 `succeeded_event` 一并传入 `runIndependentMultis`，在 `ZOK` 时直接递增（不影响正确性，仅统计精确度）。
