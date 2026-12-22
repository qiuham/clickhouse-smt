# 第 5–7 步整段偏离审查处理（`review-agy-deviation-steps5-7.md`）

依据 `docs/review-agy-deviation-steps5-7.md`（5 处必须改 + 6 处建议）和 `docs/review-openai-deviation-steps5-7.md`（无必须改，两条建议）。agy 的 5 项必须改已全部改掉；建议项按“合理就做”处理，见下表。

## 一、必须改

### L1 Context 关机顺序 + 不抛异常注销（`Context.cpp/h`、`StorageSharedMergeTree.cpp`）

- `PartsKillerThread`/`SnapshotCleanerThread` 的 `shutdown()` 从 `DatabaseCatalog::shutdown()` **之后**移到**之前**（与官方 `merge_mutate_executor`/`fetch_executor`/`moves_executor`/`common_executor`、`FileCache` 同类顺序），并照官方注释写清原因：`DatabaseCatalog::shutdown()` 可能抛异常，停在它之后的线程会滞留 `GlobalThreadPool` 导致关机死锁。
- 新增 `Context::unregisterSharedMergeTreeTable(const StorageSharedMergeTree &)`：取 `shared_merge_tree_threads_mutex` 后只在线程还在时 `unregisterTable`，已停机（`parts_killer_thread`/`snapshot_cleaner_thread` 被移出）时安全 no-op，**从不抛**。
- `StorageSharedMergeTree::flushAndPrepareForShutdown()` 改用上面的不抛接口，异常路径/延迟析构的表不再被 `getPartsKillerThread()` 的 `LOGICAL_ERROR` 打断停机链。

### L2 `SharedMergeTreeServerThread::schedule()` 自死锁（`PartsKillerThread.cpp`）

- `end_part` lambda 原为 `state->table.reset()` 再 `finishRound(key)`：若 `state->table` 持最后引用，`reset()` 同步进 `~StorageSharedMergeTree` → `unregisterTable` → 等自己下一行才会调用的 `finishRound`，自死锁。
- 改为：先 `auto table = std::move(state->table)`，再 `finishRound(key)`，`table` 在 lambda 作用域末尾（无锁、轮次已结束）才释放。

### L3 HTTP 端点摘除顺序与时机（`StorageSharedMergeTree.cpp`）

- 两个 `unregister*Endpoint()` 改成 RMT 顺序：先 `removeEndpointIfExists()`，再 `blocker.cancelForever()`，最后 `unique_lock(endpoint->rwlock)` 排空在途请求。
- `flushAndPrepareForShutdown()` 提前 `merge_coordinator.stop()` 并对已注册端点 `cancelForever()`（照 RMT 的 `stopBeingLeader()`）。
- `shutdown()` 里先摘除并排空两个端点再做 `partialShutdown()`；`~StorageSharedMergeTree()` 末尾像 `background_operations_assignee.finish()` 一样幂等兜底调两个 `unregister*Endpoint()`，异常路径不留指向已销毁 storage 的悬垂端点。

### L4 协调合并与删除范围（`MergeCoordinator.cpp`、`SharedMergeTreeMergeSelectingTask.cpp`、`StorageSharedMergeTree.cpp`）

- 新增 `StorageSharedMergeTree::partCoveredByDropRange(const MergeTreePartInfo &)`：查当前 virtual parts 里该分区的 `isFakeDropRangePart()` 记录，覆盖即真。
- `MergeCoordinator::filter()`：收集 `drop_ranges`，源分片（或结果）落在任一删除范围即判定 `usable == false`，不再准备/下发。
- `SharedMergeTreeMergeSelectingTask::claimAssigned()`：结果或任一源分片被删除范围覆盖时拒绝 claim。
- `partIsAssignedToBackgroundOperation()`：同时判 `intention-*` 与 `isFakeDropRangePart()`。

### D1 `SharedMergeTreePartsRemover` 越层裸读盘 Keeper + 误用插入故障点（`SharedMergeTreePartsRemover.cpp`、`MetadataStorageFromKeeper.{h,cpp}`）

- 移除对全局 `ONCE` 型 `smt_insert_fake_hardware_error` 的误用（`send()` 里 `fiu_do_on` 那段，以及 `FailPoints` 声明）。
- 把“无缓存列子树（child-before-parent、空节点即目录）”和 `keeperPath()` 收敛回盘层：`MetadataStorageFromKeeper::keeperPath()` 改公开，新增 `MetadataStorageFromKeeper::listSubtreePostOrder(path, out)`（内部递归读 Keeper，按本盘的“空值=目录”布局）。
- `SharedMergeTreePartsRemover` 删掉自造的 `keeperPathOfDisk()` 和 `listPostOrder()`，`removeDirectory()` 改用 `dynamic_cast<MetadataStorageFromKeeper>` 后走盘层这两个方法（非 Keeper 盘报 `LOGICAL_ERROR`）。

## 二、建议项处理

| 项 | 处理 |
|---|---|
| **L5** `MergeWorker::run()` 冷启动预热 | **已做**：判断改为 `!storage.isCoordinatedMergesTasksActivated() \|\| storage.is_readonly`（`activate=1, enable=0` 时 worker 照常上报，coordinator 不派发）。 |
| **L7** 写入/观测到 drop range 主动触发收尾 | **已做**：`syncPartsAfterPartitionCommand()` 和 `SharedMergeTreePartsUpdater::makePlan()` 观测到 drop range 时调 `reduce_blocking_parts_task.trigger()`。多副本错峰（rendezvous 优先排序）没做，列为后续。 |
| **L6** 表级 `ReplicaSet` 抽取 | **没做**：是较大重构，按建议标为第 8 步开始前评估。现状：`StorageSharedMergeTree` 直读 `replicas/` 已有 5 处独立实现。 |
| **D2** 盘层双层操作日志维护契约 | **已做**：在 `MetadataStorageFromKeeperTransaction` 的 `recordOperation` 注释里写明“新方法必须接入 recordOperation、嵌套分解须抑制重复录制”的维护契约。第 8–10 步若再需扩展普通 `commit()` 语义，不再在私有重放机上叠补丁，转而评估极小改动 `DiskObjectStorageTransaction.cpp`（红线已写进注释）。 |
| **D3** `ActionLocks::Cleanup` 接入 `OutdatedPartsQuorumThread` | **已做**：quorum thread 加 `ActionBlocker`，`run()` 检查 `isCancelled()`；`getActionLock()`/`onActionLockRemove()` 接入 `ActionLocks::Cleanup`，解除时 `trigger()`。 |
| **D4** HTTP 样板/锁名/反序列化上限 | **没做**：抽出公共发送 helper 和统一端点锁是重构，留待第 11 步加端点时一起做；`parseQuestions`/`readNames`/`readResponse` 按对端 `count` 直接 `resize` 的上限校验没加（自造纯文本协议只在本集群副本间使用，当前风险低），列为待做。 |
| **L8** 慢副本串行询问 | 不是必须改，没做。 |
| **D5** 26.8 基线设置对齐 | 不是必须改，维持现状。 |

## 三、openai 两条建议（记进报告）

1. **`_transactions` 单 owner**：证明记录命名空间按“每个盘名一个 owner”（`_transactions/<ServerUUID>/<escaped disk name>`）已经落实，只有本实例注册和清理自己的记录；后续仍保持单 owner，不引入跨实例等待。
2. **第 8 步别继续往 `StorageSharedMergeTree` 塞协议**：`StorageSharedMergeTree` 已直接持有 9 个子组件 + 多个 `friend class`；第 8 步（ALTER/Mutations）的变更更新/执行组件应收口到独立的意图管理对象（与 L6 的 `ReplicaSet`/合并意图对象一并评估），不再往表类里堆新状态和新协议。

## 四、回归与测试

- L4 回归（`step7_test.sh` 第 31 节）：`SYSTEM STOP REDUCE BLOCKING PARTS` 后 `DROP PARTITION`，再 `OPTIMIZE ... FINAL`（协调合并），验证没有意图覆盖被删范围的分片、范围内记录不被合并提交。（结果见下）
- L1/L2/L3/D1 由既有测试覆盖：`stop_all` 关机链（L1/L2 的停表/析构）、第 5 步删除链（D1 的批删除、L2 的 PartsKiller 轮次）、第 5/6 步 interserver 端点（L3）。

## 五、重跑结果（builder，北京时间约 22:56–23:42）

- 第 1 步：`delay0` 2/2，`disk` 33/33（并发 FREEZE 在内），`freeze` 4/4，`sessmoved` 6/6，`review1` 23/23，`stateless` 158 个两边各过 155、只在 Keeper 盘失败的 0。
- 第 2–7 步 + fix1：112、39、72、58、48、**110**（第 7 步旧 105 项全过，另加第 30/31 节 5 项新回归）、33 全过；各步 LOGICAL_ERROR 0 次，没有崩溃，服务器已停。
- 中间两次重跑修正：① step5 的“lost answer”回归：D1 撤掉 `smt_insert_fake_hardware_error` 误用后，改为官方语义正确的 `smt_commit_write_zk_fail_after_op`（仍只在 multi 明确 `ZOK` 后取用、保持“首个成功批次答案丢失”的原语义），step5 重跑 58/58；② step7 第 1 节原假设 DROP 后范围保留一段时间，L7 主动触发收尾后范围立即被删，已给第 1 节补 `SYSTEM STOP/START REDUCE BLOCKING PARTS`，step7 重跑 110/110（含 L4 的第 31 节回归：范围内被删分片不被协调合并 claim）。

## 六、第 1 轮复审处理（`review-agy-deviation-steps5-7-fix-1.md`，北京时间 2026-12-17 23:49 至 12-18 00:30）

agy 不放行，3 处必须改，已全部改掉；3 条建议也做了。

### 必须改

| 条 | 处理 |
|---|---|
| M1 末表自死锁、注销时持全局锁 | 已改。① `SharedMergeTreeServerThread::unregisterTable()` 去掉“最后一张表就 `stopLocked()`”：它会在线程池自己的工作线程里调 `pool->wait()`，等自己退出。现在线程只在服务器关停时停（`ContextSharedPart::shutdown()`），没有表时调度任务按 1 秒周期空转一次，不占工作线程。② `ContextSharedPart` 的两个线程改成 `shared_ptr`；`Context::unregisterSharedMergeTreeTable()` 在锁内只拷贝指针，解锁后再调会阻塞的 `unregisterTable()`（照官方 `Context.cpp` 锁内拷贝、锁外关闭的做法）。 |
| M2 后台清理不用故障点 | 已改。`SharedMergeTreePartsRemover` 不再取任何故障点（`smt_insert_fake_hardware_error`、`smt_commit_write_zk_fail_after_op` 都不取）：这两个都是全局一次性故障点，后台清理线程会抢先吞掉写入和分区命令测试要用的那一次。`step5_test.sh` 第 7 节删掉“一批回包丢失，余下的下一轮做完”这一项（所以第 5 步从 58 项变成 57 项）。中途中断后续删的场景仍由同节后半段覆盖：删批次时 `kill -9` 停掉 s2，重启后下一轮删完（“after the restart: removed”）。 |
| M3 关停顺序 | 已改。`flushAndPrepareForShutdown()` 第一步就停重启线程（`restarting_thread.shutdown(true)`，它会等进行中的一轮跑完），之后才停协调者、取消两个端点。这样重启线程不会把刚停的协调者再拉起来，也不会晚注册端点。析构函数末尾兜底注销两个端点的调用包进 `try/catch`。 |

### 建议

| 条 | 处理 |
|---|---|
| S1 收尾任务空转 | 已改。删掉 `makePlan()` 里无条件触发收尾任务；改为 `updateVirtualParts()` 只在本轮真正变了的分区里读到删除范围时触发一次。分区命令提交后的触发保留。 |
| S2 第 31 节没真跑方式 B | 已改。去掉 `$NOBG`，用和第 6 步一样的短周期协调设置，并用 `Trivial` 合并选择器（它一次合并 10 个分片）。分区 1 写 12 个分片，分区 0 写 3 个分片后 DROP（停着收尾任务，记录留在范围下）。断言：分区 1 被方式 B 合并；分区 0 下没有任何 `intention-*`。 |
| S3 盘层列子树复用工具 | 已改。`listSubtreePostOrderImpl` 用 `joinKeeperPath()` 拼路径，用 `isServiceNode()` 跳过服务节点，每页大小用 `KeeperBlobManager::multiReadBatch()`（取 `keeper_multiread_batch_size` 和请求大小上限的较小值）。 |

### 第 31 节失败的原因

全量跑（北京 23:53 至 00:11）里第 7 步有 1 项失败：“partition 1 is merged by the coordinated merge”。原因是测试写错了期望，不是 L4 拦错了分区：

1. 第一版只给分区 1 写 2 个分片；默认的合并选择器不合并这么少的小分片（第 6 步测试注释里也写了）。
2. 换 `Trivial` 选择器后，它要凑满 10 个分片才合并；第二版只写 6 个，仍不合并。
3. 在新起的两台服务器上用同样设置、不做任何 DROP 单独试，6 个分片同样不合并。这说明和删除范围无关。

现在分区 1 写 12 个分片。应该合并的只有分区 1；分区 0 的 3 个分片在删除范围下，不该被任何意图锁住。

### 重跑结果

- 全量（北京 12-17 23:53 至 12-18 00:11，同一个改完的二进制）：第 2–4 步 112/39/72，第 5 步 57/57（少的 1 项是 M2 删掉的回包丢失项），第 6 步 48/48，第 7 步 110 过 1 失败（第 31 节，原因见上），fix1 33/33。
- 只改了第 7 步测试脚本（第 31 节），代码没再动。第 7 步单独重跑（北京 12-18 00:25 至 00:27）：111/111 全过，LOGICAL_ERROR 0 次，没有崩溃，服务器已停。
- 第 1 步没重跑：本轮盘层只改了 `listSubtreePostOrder`（只有分片删除批量路径用它），由第 5 步第 7 节的分批删除和重启续删覆盖，已过。
