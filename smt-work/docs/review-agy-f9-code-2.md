# F9 第 2 轮代码审查与 Colab 测试方案意见（agy）

- **审查时间**：2026-12-22
- **代码基准**：`/home/ham/work-clickhouse-smt/ClickHouse-official`（`main` = `ae8442fdb`，`git diff f9-base HEAD`：18 文件 `+738/-407`，已核与 `docs/2026-12-20-f9-impl-r1.diff` 字节一致、`git diff --check` 通过；未改代码、未编译、未运行测试，以下结论均基于源码与脚本静态核查）。
- **审查依据**：`docs/2026-12-20-f9-round1-fix-brief.md`、`docs/2026-12-20-full-project-fix-plan.md` 第十七/十八节、`docs/review-agy-f9-code-1.md` / `review-agy-f9-m1-final{2,3}.md`、`docs/review-openai-f9-code-1.md` / `review-openai-f9-m1-final{2,3}.md`、`docs/2026-12-22-colab-test-plan.md`。

---

## 总结论

- **F9 第 2 轮代码审查结论：不放行（2 项必须改，6 项建议）**。
  - 上一轮的 **M2、M3、M4、故障点零改 `FailPoint.cpp`、官方 4+2 文件范围、`loadReplicaFromKeeper` 改 `std::expected` 的调用方**均已按 brief 落地。
  - **但 M1 第 1 轮修改新引入 1 项永久自锁缺陷（必须改 #1）**：`restoreMetadataVersionAfterRestart` 在 `replace_with_target` 中误检了 `storage.partial_shutdown_event.tryWait(0)`，而 `partial_shutdown_event` 会在任何 `partialShutdown()` 时置位且直到 `tryStartup()` 末尾成功才会重置，导致经由 `SYSTEM RESTART REPLICA`、会话过期或 `run()` 捕过一次非 Keeper 异常的副本永远无法修复 `.sql`、永久卡死在只读模式。
  - **同时 `SharedMergeTreeSinkPatch.cpp` 存在 1 项明确的失败路径对象清理缺陷（必须改 #2）**：已知未发布路径 `:341` 抛异常会漏删已提交盘对象；`:413/:488` 对既非硬件错误也非用户错误的返回码（如 `ZCLOSING`、`ZSYSTEMERROR`）未经 fence 消歧就调用 `remove_uncommitted_parts()`，存在误删可能已发布对象的风险。
- **Colab 测试方案（第四节三个问题）**：见文末第二大部分，已逐问给出结论、具体脚本与行号、及 4 处 `common.sh` 之外遗漏的硬编码端点提醒。

---

## 第一部分：F9 第 2 轮代码审查

### 一、必须改（2 项）

#### 1. 【必须改 · M1 新引入自锁，方面①③】`restoreMetadataVersionAfterRestart` 误检 `storage.partial_shutdown_event`，导致任意 `partialShutdown()` 后需要替换 `.sql` 的副本永久只读

- **文件:行号**：
  - `src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:1117`
  - 关联：`src/Storages/StorageSharedMergeTree.cpp:1103`（`partialShutdown()` 置位 `partial_shutdown_event.set()`）
  - 关联：`src/Storages/SharedMergeTree/SharedMergeTreeRestartingThread.cpp:81, 128, 173, 181, 289, 307`
- **问题说明**：
  - `partial_shutdown_event` 是 `RestartingThread` 在 `partialShutdown()` 中置位、用来中断外部前台等待线程（如 `waitForMetadataVersion`、写延迟）的信号，**只有在 `tryStartup()` 全部成功执行到 `:289` 时才会调用 `storage.partial_shutdown_event.reset()`**。
  - `SharedMergeTreeMutations.cpp:1117` 照搬了外部查询线程的写法：
    ```cpp
    if (storage.shutdown_called || storage.shutdown_prepared_called || storage.partial_shutdown_event.tryWait(0))
        return SharedMergeTreeStartupResult::Failed;
    ```
    把它放进了 `RestartingThread` 自己调用的恢复路径 `replace_with_target` 里，导致“需要进入 `tryStartup()` 成功才能重置 `partial_shutdown_event`，但 `partial_shutdown_event` 置位又阻止 `tryStartup()` 成功”的永久死锁（livelock）。
- **触发序列（三条路径均可确定性触发）**：
  1. **`SYSTEM RESTART REPLICA`**：某副本本地 `.sql` 为未记录中间版 `v2`（Keeper `L=0, H=3`），或库未就绪延后期间收到 `SYSTEM RESTART REPLICA` → `SharedMergeTreeRestartingThread::restart()`（`:81`）先调 `partialShutdown()` 置位 `partial_shutdown_event` → 调 `runImpl(true)` → 后续进入 `replace_with_target()` 时 `:1117` 看到 `partial_shutdown_event.tryWait(0) == true` 直接返回 `Failed` → 跳过 `:289` 的 `reset()` → 此后每轮后台重试永久返回 `Failed`，表永不激活。
  2. **冷启动期间偶发一次非 Keeper 异常**：冷启动首轮延后后，第 2 轮进入 `restoreMetadataVersionAfterRestart`，若并发修改超 100 轮抛 `ErrorCodes::ABORTED`（`SharedMergeTreeMutations.cpp:1054`）或 `applyStructureVersion` 等表锁超时抛 `DB::Exception` → `tryStartup()`（`:307`）仅吞 `REPLICA_IS_ALREADY_ACTIVE` 而重抛给 `run()` → `run()`（`:128`）在 `catch (...)` 里调 `partialShutdown()` 置位 `partial_shutdown_event` → 之后所有重试在 `:1117` 永久返回 `Failed`。
  3. **运行中会话过期**：副本此前 `.sql` 已推进到纯结构 `v2` 但 `publishReplicaMetadataVersion` 失败（Keeper 仍 `L=0`），随后另一副本推进到 `v3`；此时本副本会话过期 → `runImpl()`（`:173` 或 `:181`）先调 `partialShutdown()` 置位 `partial_shutdown_event` → `tryStartup()` 进 `replace_with_target()` 命中 `:1117` → 永久只读。
  - 注：`test/fix-full/fixfull_test.sh:414,432,447` 的 M1 用例全用整进程 `stop_pid` + `start_server`（新进程里 `partial_shutdown_event` 初始为未置位），因此未能暴露此问题。
- **最小改法**：
  - 将 `src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:1117` 改为仅检查全停机标志：
    ```cpp
    if (storage.shutdown_called || storage.shutdown_prepared_called)
        return SharedMergeTreeStartupResult::Failed;
    ```
  - 并在 `test/fix-full/fixfull_test.sh` 补一条“经历 `SYSTEM RESTART REPLICA`（或 `run()` 异常触发 `partialShutdown()`）后仍能经 `replace_with_target` 自愈激活”的回归用例。

---

#### 2. 【必须改 · SinkPatch 失败路径对象漏删与误删，方面①】`SharedMergeTreeSinkPatch::onFinish` 在 `:341` 抛异常会漏删已提交对象；`:413/:488` 对非硬件/非用户错误会未经消歧误删可能已发布对象

- **文件:行号**：
  - 漏删：`src/Storages/SharedMergeTree/SharedMergeTreeSinkPatch.cpp:341`（及 `:187-192, 472-475` 循环内无单 part 异常隔离）
  - 误删：`src/Storages/SharedMergeTree/SharedMergeTreeSinkPatch.cpp:413, 486-490`（对照 `src/Common/ZooKeeper/IKeeper.h:85-123`、`IKeeper.cpp:115-135` 及 `src/Storages/SharedMergeTree/SharedMergeTreeSink.cpp:791-808`）
- **触发序列**：
  1. **漏删已提交对象**：Step 1（`:159`）已对所有 patch part 执行 `commitTransaction()`，此后 `~MergeTreeTemporaryPart` 不会撤销已提交对象。`send_with_directory_retries()` 首次 `tryMultiNoThrow` 因并发首次建 patch 分区目录返回 `ZNODEEXISTS`（明确未应用），进入 `:331-353` 重试循环。循环内 `:341` 调用 `holder.zookeeper->exists(...)` **没有任何 `try/catch`**；若此时 Keeper 连接闪断/超时抛出 `Coordination::Exception`，异常直接跳出 `onFinish()`，未调用 `remove_uncommitted_parts()`，本批已提交到共享盘的 patch 目录永久泄漏为孤儿对象。
  2. **误删可能已发布对象**：`tryMultiNoThrow` 返回既非 `ZOK`、又非 `isHardwareError(code)`、也非 `isUserError(code)` 的错误码——例如 `ZCLOSING (-116)`、`ZSYSTEMERROR (-1)`、`ZRUNTIMEINCONSISTENCY (-2)`、`ZDATAINCONSISTENCY (-3)`（见 `IKeeper.cpp:115-135`），或除 `ZBADARGUMENTS` 外 `responses.empty()` 的异常返回。`:413` 的 `if (Coordination::isHardwareError(code))` 为 `false`，直接落到 `:486-490`（注释误以为一定是 `user error`），**未经 `getZooKeeperAfterFence()` 和 `attempt` 核对就直接执行 `remove_uncommitted_parts()`**，把可能已在 Keeper 生效的 patch part 的共享盘对象删掉，导致表读到坏 part（404）。对比普通 INSERT（`SharedMergeTreeSink.cpp:801-806`）：已正确将 `!Coordination::isUserError(outcome.code) || outcome.responses.empty()` 保留在 `MaybeSent` 走结果未知消歧。
- **最小改法**：
  1. 在 `:335-346` 调 `holder.zookeeper->exists(...)` 外包 `try { ... } catch (...) { remove_uncommitted_parts(); throw; }`（此处前一次 multi 已由 `ZNODEEXISTS` 证实未应用，清理绝对安全）。
  2. 将 `:413` 的未知结果条件改为与 `SharedMergeTreeSink.cpp` 对齐：
     ```cpp
     if (Coordination::isHardwareError(code)
         || (!Coordination::isUserError(code) && code != Coordination::Error::ZBADARGUMENTS)
         || (code != Coordination::Error::ZBADARGUMENTS && responses.empty()))
     ```
     确保除 `ZBADARGUMENTS`（发送前拒收）和带 `responses` 的 `isUserError`（明确未应用）外，所有其他错误码一律走 fence + `attempt` 消歧，绝不盲删。
  3. 顺手在 `remove_uncommitted_parts()`（`:187-192`）和 `all_absent`（`:472-475`）对每个 part 的 `removeSharedRecursive(false)` 像 Step 1（`:169-177`）一样单条包 `try/catch` + `tryLogCurrentException`，防止首个 part 删除报错中断循环导致其余 part 漏删。

---

### 二、建议（6 项，非阻塞）

#### S1. `restoreMetadataVersionAfterRestart` 的锁序偏离原约定，且 `:1108/:1121` 连续两次查库缺少表对象身份复核（方面①）
- **文件:行号**：`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:1032, 1108-1127`
- **核查结论（锁序专项）**：
  - 当前锁序：`restart_mutex`（调用方）→ `apply_structure_mutex`（`:1032`）→ `update_mutex` → `mutations.mutex`（两锁在 `update()` 返回时释放）→ `DatabaseCatalog::databases_mutex` → `Database::mutex` → `LoadJob::mutex`（三锁在 `getDatabaseStartupState()` 返回时释放）→ `storage.lockForShare` → `storage.lockForAlter` → `Database::alterTable`（`Database::mutex`）→ `storage.lockParts()`。
  - 经核 `DatabasesCommon.cpp:600-625`（`shutdown` 放锁后再调 `flushAndPrepareForShutdown`）、`InterpreterDropQuery.cpp:300,362`（先 `flushAndShutdown` 再 `lockExclusively`）、`SharedMergeTreeAlterMutations.cpp:508,631`（`alter()` 不取 `apply_structure_mutex` 且放 `alter_lock` 后才 `waitForMetadataVersion`），**未发现与上述路径构成真实 AB-BA 死锁的反向持锁链**。
  - 但 `:1108` 与 `:1121` 在持有 `apply_structure_mutex` 下背靠背调了两次 `getDatabaseStartupState()`（中间无耗时操作，实际未拉开检查时机），且未落实 brief §2 要求的“落盘前复核表身份”（`current_database.database->tryGetTable(table_id.table_name) == storage.shared_from_this()`；虽有 `DatabaseOrdinary::alterTable:898` 的 UUID 校验兜底，但仅靠名字重查略弱）。
- **最小改法**：去掉重复的背靠背查库，在真正调 `applyStructureVersion` 前顺手复核一次 `storage.getStorageID()` 对应的表仍注册在同一 `database` 下且对象指针相同。

#### S2. `applyStructure()` 顶部的历史发布重试分支未传入 `storage.replica_czxid`（M2 一致性，方面①）
- **文件:行号**：`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:1234-1240`
- **说明**：`applyStructureVersion`（`:1330-1331`）已带上 `storage.replica_czxid` 给 `publishReplicaMetadataVersion`，但 `applyStructure()` 顶部 `:1238` 的补写分支漏传该参数，导致 `expected_replica_czxid` 取默认值 `-1`、跳过 `CheckStat(replica_path, -1, replica_czxid)`。
- **最小改法**：`:1238` 显式传入 `storage.replica_czxid`（或在 `publishReplicaMetadataVersion` 内部对 `expected_replica_czxid < 0 && storage.replica_czxid > 0` 自动兜底）。

#### S3. `SharedMergeTreeSinkPatch.cpp:493` 分区冲突重算前复核未校验 `czxid`（M2 一致性，方面①）
- **文件:行号**：`src/Storages/SharedMergeTree/SharedMergeTreeSinkPatch.cpp:493-494`
- **说明**：`:365-367` 校验了 `current_version > holder.metadata_version || replica_metadata_stat.czxid != previous_czxid`，但 `:493` 仅检查 `read_replica_metadata_version() > holder.metadata_version`，未检查 `replica_metadata_stat.czxid` 是否变更。
- **最小改法**：在 `:493` 前记录 `previous_czxid = replica_metadata_stat.czxid`，将判断改为 `read_replica_metadata_version() > holder.metadata_version || replica_metadata_stat.czxid != previous_czxid`。

#### S4. `earlier_unfinished` 分支遇 `alter_version == L` 且 `metadata_str` 为空的防御（方面①）
- **文件:行号**：`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:1149-1158`
- **说明**：若存在 `alter_version == replica_version` 但 `metadata_str.empty()` 的异常/旧条目，循环会跳过它使 `at_replica_version == nullptr`，进而落到 `resolved(replica_version)` 放行，而 `:1208` 对 `stopped_at_unfinished` 缺 `metadata_str` 会保守返回 `Failed`。
- **最小改法**：区分“不存在 `alter_version == L` 的条目（只有 `< L` 未完成，安全保持 `L`）”与“存在 `alter_version == L` 但 `metadata_str` 为空（返回 `Failed`）”。

#### S5. `DatabaseAtomic.h` 与 `DatabaseReplicated.h` 显式 `#include "config.h"`（方面②）
- **文件:行号**：`src/Databases/DatabaseAtomic.h:71,88`、`src/Databases/DatabaseReplicated.h:139`
- **说明**：`CLICKHOUSE_CLOUD` 仅在 `config.h`（`src/Common/config.h.in:6`）定义，未通过 `-DCLICKHOUSE_CLOUD=1` 全局传入。经追踪头文件树，当前 `DatabaseAtomic.h` 经 `DatabaseOrdinary.h -> DatabaseOnDisk.h -> Disks/IDisk.h:26` 传递包含了 `"config.h"`，因此目前不会发生未定义宏导致的 ODR/vtable 错位；但 `getDatabaseStartupStatus()` 是 `virtual` 函数，显式在 `DatabaseAtomic.h` 顶部补 `#include "config.h"`（同 `src/Access/AccessControl.h:11`）可杜绝未来头文件重构引发静默 ABI 错位。

#### S6. 测试脚本小笔误与覆盖补强
- **文件:行号**：`test/fix-full/fixfull_test.sh:408-410`
- **说明**：`:409-410` 连续两次 `check ... "0" "$?"`，第二行检查的是第一行 `check` 函数的退出码而非 `kc`（笔误）。另建议在修完必须改 #1 后补加：① `SYSTEM RESTART REPLICA` 触发 `replace_with_target` 回归；② 落盘 `.sql` 后首次 publish 失败的自愈出口；③ `async_load_databases=1` 同库多表延后激活验证。

---

### 三、逐项复核结论（对照交办与专项核查点）

| 审查项 | 结论 | 核查要点与代码位置 |
|---|---|---|
| **M1（延后激活与官方 4 文件）** | **不放行（见必须改 #1）** | 官方仅改批准的 `DatabaseAtomic.{h,cpp}` 与 `DatabaseReplicated.{h,cpp}`，全包 `#if CLICKHOUSE_CLOUD`，锁内只拷 `LoadTaskPtr`、放锁读状态；SMT 侧精确 `typeid_cast` 白名单；`setSharedPathOnDisk` 已后移（`StorageSharedMergeTree.cpp:664`）；`SharedMergeTreePartitionCommands.cpp:1321` 已补 `arePartsLoadedOnce()`；恢复决策与 `allow_equal_version` 防倒退逻辑闭环。唯一阻塞缺陷是 `SharedMergeTreeMutations.cpp:1117` 误检 `partial_shutdown_event`。 |
| **专项：`WaitDatabaseStartup` 会不会永远等或漏发 `startup_event`** | **放行（附已知配置边界）** | ① **不会漏发 `startup_event`**：`SharedMergeTreeRestartingThread.cpp:133-139` 在 `first_time == true` 时无论结果是 `Started` / `WaitDatabaseStartup` / `Failed` 均设置 `ReadonlyReplica`、调用 `startup_event.set()`、清 `first_time`；停机路径 `shutdown(true)`（`:389`）和 `flushAndPrepareForShutdown()`（`StorageSharedMergeTree.cpp:1080`）也会补发。② **正常配置下不会永远等**：服务启动（`loadMetadata.cpp:315`）与运行期 `CREATE/ATTACH DATABASE`（`InterpreterCreateQuery.cpp:486`）均经 `TablesLoader::startupTablesAsync()` 创建并完成 `startup_*_database_task`；依赖任务失败/取消会通过 `AsyncLoader` 传递到 `job->status()`（`FAILED`/`CANCELED`），进而退出 100ms 等待转指数退避；`waiting_for_database_startup` 期间在 `runImpl()` 顶部短路（`:148-160`），0 Keeper I/O。③ **已知配置边界（推断）**：若服务端配置 `ignore_table_dependencies_on_metadata_loading`（`TablesLoader.cpp:39,45`），`startupDatabaseAsync()` 永不调用、`task` 永为空，返回 `std::nullopt` 后走 `Failed` 指数退避（非 100ms 死等，但需替换 `.sql` 的表会持续 readonly）。 |
| **专项：`restoreMetadataVersionAfterRestart` 锁顺序** | **放行（附 S1）** | 见 S1：锁序 `restart_mutex -> apply_structure_mutex -> (update_mutex -> mutex) -> (databases_mutex -> db.mutex -> job.mutex) -> lockForShare -> lockForAlter -> db.alterTable -> lockParts`，全仓核查无反向持锁环路；建议顺手补齐表对象身份复核。 |
| **专项：`loadReplicaFromKeeper` 改 `std::expected` 后各调用方** | **放行** | 全仓仅 2 处调用：① 构造 `StorageSharedMergeTree.cpp:267`（`if (auto path_on_disk = loadReplicaFromKeeper(zookeeper, false))`），`WaitDatabaseStartup`/`Failed` 均不调 `initializeSharedDirectory` 且不设 `shared_path_on_disk`；② `SharedMergeTreeRestartingThread.cpp:245-252`（`!load_result` 精确分流 `WaitDatabaseStartup` 置位 `waiting_for_database_startup` 与 `Failed` 清位，成功则 `std::move(*load_result)`）。无遗漏调用方。 |
| **M2（恢复补写 CAS 与写端 `czxid`）** | **放行（附 S2、S3）** | 恢复补写（`SharedMergeTreeMutations.cpp:1096,1331,1339-1351`）同批带 `CheckStat(replica_path, -1, replica_stat.czxid)` 和 `CheckStat(metadata_version, version_stat.version, version_stat.czxid)`；冲突抛异常交退避，不覆盖、不放写。普通 INSERT（`SharedMergeTreeSink.cpp:736,872`）与补丁（`SharedMergeTreeSinkPatch.cpp:224,366`）已改核 `czxid` 且换实例即退出。 |
| **M3（锁外读 `is_done`）** | **放行** | `SharedMergeTreeMutations.cpp:1032, 1066-1081` 已持 `apply_structure_mutex`，锁内拷 `{entry, is_done}` 值快照，锁外不读可变 `status->is_done`、不持 `mutex` 做 Keeper I/O；公共 pair 一致读限 100 轮（`:1044`）。 |
| **M4（重试上限与错误分类）** | **放行** | 普通 INSERT（`SharedMergeTreeSink.cpp:866-883`）超限时 `retries_ctl.stopRetries()` + `setUserError` + `return`（已核 `ZooKeeperRetries.h:191-215` 立即抛错不再发下轮，外层按 `NotSent` 清理）。补丁（`SharedMergeTreeSinkPatch.cpp:358-375, 493-494`）每次 `ZBADVERSION` 先重读分类再判预算（含 `max_retries=0` 与最后一次撞升版），分区冲突重算前也复核结构版本。 |
| **专项：`SinkPatch` 所有失败路径对象清理** | **不放行（见必须改 #2）** | Step 1 catch（`:165-179`）、前读 catch（`:201-211`）、`check_size`（`:280-285`）、`abort_for_structure_change`（`:193-197`）与 `all_absent`（`:469-476`）均正确清理；但 `:341` `exists()` 抛异常会漏删，`:413/:488` 对 `ZCLOSING`/`ZSYSTEMERROR` 等非硬件非用户错误会误删可能已发布对象。 |
| **故障点与官方改动合规** | **放行（附 S5）** | `src/Common/FailPoint.cpp` 已恢复 0 改动，复用官方 `smt_sleep_in_constructor` 与 `smt_add_part_sleep_after_add_before_commit`；官方文件仅动批准的 4 个数据库文件与 `MergeTreeData.{h,cpp}`。 |

---

## 第二部分：对 Colab 测试方案（`docs/2026-12-22-colab-test-plan.md` 第四节）的意见

### 问题 1：用 MinIO 代替 WEKA，有哪些结论不能沿用？

逐项对照 SMT 与 ClickHouse S3 代码路径：

| 维度 | SMT/ClickHouse 实际用法（代码依据） | MinIO 代替 WEKA 时**不能沿用**的结论 |
|---|---|---|
| **条件写（`If-None-Match`）** | `src/IO/WriteBufferFromS3.cpp:643-644, 727-728` 仅在显式设置 `object_storage_write_if_none_match` 时发送；SMT 的 `s3_with_keeper` 盘（`MetadataStorageFromKeeper`）靠 Keeper multi/CAS 保证原子性，每个对象独立 UUID key，**不依赖 S3 条件写**。 | **SMT 核心正确性结论可沿用**；但官方 stateless 中测试 `s3()` / 数据湖条件写的用例结果**不能沿用**到 WEKA（MinIO 与 WEKA 对 `If-None-Match: *`、条件 `CopyObject` 的支持及返回码 `412`/`409` 可能存在差异，【推断】）。 |
| **列举一致性（`ListObjectsV2`）** | `S3ObjectStorage::listObjects`（`src/Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.cpp:358-412`）处理分页和空页；SMT 日常读写与 `step13_gc` 只读 Keeper，仅 `BACKUP/RESTORE TO S3` 与个别脚本对象数核对会 LIST。 | 单机 MinIO 强一致、无网关缓存；WEKA 分布式网关高并发写删下的分页一致性、尾延迟与空页边界表现**不能用 MinIO 的全通过替代验证**（【推断】）。 |
| **删除后立即读 / 瞬态 404** | SMT 靠 `BlobKiller` 延迟删，正常路径不会刚删就读；但历史记录（`2026-12-20-full-project-fix-plan.md:274`）显示 WEKA 在全量 stateless 中出现过 **16 个偶发 S3 404 / Code 499**。 | 本机回环 MinIO 不会复现 WEKA 分布式网关的瞬态 404/499、TLS 握手开销、跨节点延迟与连接池抖动；**MinIO 上 0 次 404/499 不能用来推论 WEKA 侧无瞬态重试问题**，也不能直接拿 MinIO 上的 S3 超时配置套用 WEKA。 |
| **分段上传与服务端复制（Multipart / `UploadPartCopy`）** | `MetadataStorageFromKeeperTransaction::copyObjects`（`MetadataStorageFromKeeper.cpp:1325-1356`）和 `BACKUP TO S3` 走 `S3ObjectStorage::copyObject`（`S3ObjectStorage.cpp:656`），大对象走 16 MiB 分片 `UploadPartCopy`。`docs/2026-12-16-q9-weka-s3-copy-speed.md` 实测 WEKA 小对象 `CopyObject` ~26ms/个。 | ① **性能与耗时/超时估算完全不能沿用**（MinIO 走本地盘+回环，没有 WEKA 小对象 26ms 固定延迟）；② MinIO 与 WEKA 在大对象 Multipart Upload / `UploadPartCopy` / `AbortMultipartUpload` 的最小分片、ETag 格式、并发限流细节上可能不同（【推断】），MinIO 仅能验证 ClickHouse 协议逻辑，不能替代 WEKA 大对象复制兼容性验收。 |
| **批量删除上限（`DeleteObjects`）** | `S3ObjectStorage::removeObjectsImpl`（`S3ObjectStorage.cpp:424-455`）按 `objects_chunk_size_to_delete`（默认 1000）调 `DeleteObjectsRequest`，`BlobKiller` 走此路径。 | MinIO 默认按 AWS 1000 key 批删且本地无网关限流；WEKA 对单批 key 上限、请求体大小、`Content-MD5`/校验头及批量部分失败返回体的真实兼容性与吞吐表现**不能由 MinIO 直接外推**（【推断】）。 |

- **附（脚本改造实查提醒）**：方案第三节第 1 步写“只替换 `common.sh` 里的 S3 地址”，实查仓库中硬编码 `https://s3.brquant.com:9000` 共有 **6 处**：
  1. `test/step1-disk/common.sh:35`
  2. `test/step2-engine/common.sh:46`
  3. `test/step3-virtual-parts/common.sh:34`
  4. `test/step9-lwu/common.sh:38`
  5. `test/stateless-official/server.sh:37`
  6. `test/step1-disk/review1_test.sh:40`（硬编码无前缀端点）
  - 此外 `test/step2-engine/server{1,2}.xml:38`、`test/step1-disk/server*.xml:40`、`test/stateless-official/setup.sh:64` 引用了 `/work/test-config-cloud/ca-bundle.crt`，在 Colab 上即便 MinIO 用 `http://`，也建议先拷贝系统 `/etc/ssl/certs/ca-certificates.crt` 到该路径，防止 OpenSSL 客户端初始化加载失败。

---

### 问题 2：关掉 JIT / DWARF / BLAKE3 的二进制，stateless 结果和上次基线（13002 / 1301 / 528）怎么比才公平？

1. **先明确事实：不能直接比 `OK / FAIL / SKIP` 总数**。
   - 核 `tests/clickhouse-test:5618-5625` 与 `:3085-3089`：测试框架仅根据 `system.build_options` 自动跳过带有 `use-<flag>` 标签的用例。
   - 核 `tests/queries/0_stateless/`：全库**没有任何用例带 `use-embedded-compiler`、`use-blake3` 或 `use-dwarf-parser` 标签**；依赖这三项的用例多标为 `no-fasttest`（如 `02456_BLAKE3_hash_function_test.sql:1`、`02161_addressToLineWithInlines.sql:1`），而 `test/stateless-official/run.sh:74` 未传 `--fast-tests-only`。
   - 因此关闭这三项后，受影响用例**不会计入 SKIP（528 基本不变），而是直接变成 FAIL**：
     - **BLAKE3 关闭**（`USE_BLAKE3=0`）：至少 3 个直接用例（`02456_BLAKE3_hash_function_test.sql`、`02945_blake3_msan.sql`、`03593_funcs_on_empty_string.sql`）及依赖 `system.functions` 列表的用例报 `UNKNOWN_FUNCTION` / 列表差异；
     - **JIT 关闭**（`USE_EMBEDDED_COMPILER=0`）：全库 85 个涉及 `compile_expressions` / `compile_aggregate_expressions` / `compile_sort_description` / JIT 的用例中，断言 `CompileExpressions*` 事件或 JIT 编译日志的用例将直接失败；
     - **DWARF + 调试符号关闭**（`USE_DWARF_PARSER=0`）：约 53 个涉及 `addressToLine*` / `system.stack_trace` / `query_profiler` / `trace_log` 符号化用例（如 `02161_addressToLineWithInlines.sql`、`00974_query_profiler.sql`、`02225_unwinder_dwarf_version.sh`）会因缺少 DWARF 行号/内联栈而失败。
   - 反过来，原基线里有 16 个 WEKA 偶发 404/499 失败在本地 MinIO 上可能转 `OK`，直接比总数还会把真回归掩盖在净增减里。
2. **公平可复核的对比流程（建议直接按此执行）**：
   - **第 1 步（受影响 28 个测试做同构 A/B）**：用**完全相同的 Colab 编译参数、MinIO、`-j` 并发**分别编 `f9-base`（`e6b680be9`）与 `HEAD`（`ae8442fdb`），在 28 个受影响用例上直接做同构 A/B。
   - **第 2 步（全量跑完后用 `compare.py` 抽差异集）**：`HEAD` 跑完 `smt` 全量后，用 `test/stateless-official/compare.py` 对照上次基线 TSV，**忽略绝对总数**，只提取 `*-regressed.tsv`（上次 `OK`、这次 `FAIL`）和 `*-other.tsv`。
   - **第 3 步（对 `*-regressed.tsv` 跑同构对照组逐条清零）**：只把 `*-regressed.tsv` 中的用例列表（规模小、几分钟即可跑完）在 Colab 上用以下对照组复跑：
     - 用**同一 `HEAD` 二进制的 `plain` 模式**（`test/stateless-official/run.sh:28`）跑一遍：若在 `plain` 下以完全相同的错误失败（`UNKNOWN_FUNCTION (BLAKE3)`、`addressToLine` 符号缺失、`CompileExpressions` 计数为 0、`system.build_options` 差异），直接确认为**编译裁剪引入的非 SMT 失败**；
     - 其余在 `plain` 下通过的用例，用 **`f9-base` 的同构 `smt` 二进制**（并在必要时 `--jobs 1` 排除 8 核争抢）复跑：
       - `f9-base` 同样失败且在低并发下两者均通过 → **8 核资源超时/争抢**；
       - `f9-base` 通过而 `HEAD` 失败 → **真实 F9/SMT 回归，必须阻断**。
   - **硬门禁不因裁剪放宽**：`fatal.txt` 为空、`empty-component.tsv` 为 0 行、无 hung query、无新增非预期 `LOGICAL_ERROR`。

---

### 问题 3：8 核下哪些 step 用例的固定等待时间可能误报？

以下均为实查脚本中**未用轮询 `wait_eq`、直接依赖裸 `sleep` 或窄超时窗口**的位置；不改脚本断言的前提下，若 8 核跑出以下条目 FAIL，应优先按本清单核对是否为时序误报：

#### A. 高风险（8 核 + MinIO 下最容易误报）

1. **`test/step11-leader/step11_test.sh:193-197`**（6 个 server + 1 个 Keeper = 7 进程挤 8 核）
   - 代码：`R0=$(ev 9601 SharedMergeTreeReplicaSetUpdateTaskRuns); sleep 2; R1=...`，断言增量在 `[4, 13]`（200ms 节流）。
   - 风险：7 进程争 8 核，2 秒内稍有调度延迟即可能 `< 4` 误报。另同文件 `:276-281`（`sleep 8` + 15 次 `sleep 1` 等 6 节点连接池会话全部失效重连）在 8 核繁忙时窗口也较紧。
2. **`test/step5-deletion/step5_test.sh:66-71`**（长读保护 outdated 分片）
   - 代码：后台 30 行 × `sleepEachRow(0.3)` = 9 秒长读，主线程 `sleep 1` → `OPTIMIZE TABLE d.r1 FINAL` → `sleep 5` → 断言仍未 condemned。
   - 风险：若 `OPTIMIZE TABLE d.r1 FINAL` 在 8 核 + MinIO 下耗时超过 3 秒（`1 + >3 + 5 > 9`），后台长读会在断言前提前结束，分片随即进入 `condemned_parts` 导致误报 FAIL。
3. **`test/step5-deletion/step5_test.sh:169-181`**（`shared_merge_tree_inactive_replica_cutoff_seconds = 12` 两次失活）
   - 代码：`stop_pid s2` → `OPTIMIZE` → `sleep 7` 断言未移走；再更新 `host` → `sleep 8` 断言仍未移走。
   - 风险：第一段若 `stop_pid` + `OPTIMIZE` 耗时 > 5s，累计超过 12s cutoff 提前移走即误报；第二段 `sleep 8` 加上前后多次 `q1` 开销若超 12s 同样误报。
4. **`test/fix-batch/fix1_test.sh:99-103`**（高频写入期间 `s2` 持续推进）
   - 代码：后台 300 次串行启动 `clickhouse client` 写入（间隔 0.05s），主线程 `sleep 8` 取 `C1`、`sleep 6` 取 `C2`、`sleep 6` 取 `C3`，要求严格 `0 < C1 < C2 < C3`。
   - 风险：8 核下高频拉起 `clickhouse client` 进程 + MinIO 写若把 `s2` 批加载挤住超过 6 秒（`C1 == 0` 或 `C2 == C1`），或若跑得过快在 20 秒内写完（`C3 == C2`），都会直接误报。
5. **`test/fix-full/fixfull_test.sh:289-290, 305-308, 323-324, 337-338, 468-470`**（F9 并发窗口 `sleep 1`）
   - 代码：后台新启 `clickhouse client` 命中 5s failpoint，主线程仅 `sleep 1` 即检查盘目录或发并发 `ALTER`：
     - `:305-308` 最脆弱：仅 `sleep 1` 就断言共享盘已出现 `patch-%` 目录（`:308`），8 核下 `client` 启动 + `UPDATE` 写 patch + 盘提交完全可能超过 1 秒导致误报；
     - `:289-290, 323-324, 337-338`：若 `client` 启动耗时 > 1 秒，`ALTER` 先完成，INSERT/UPDATE 按新结构直接成功、拿不到预期 `ABORTED` 误报；
     - `:468-470`：`sleep 1` 后查 `system.processes` 断言 `CREATE TABLE` 正在运行，启动慢于 1 秒会误报。

#### B. 中风险（负载叠加或单脚本总超时可能触发）

6. **`test/step9-lwu/step9_test.sh:52-54, 140-142`**
   - `:52-54`：`OPTIMIZE TABLE d.p FINAL` 后裸 `sleep 3`（非 `wait_eq`）直接断言 merge 已物化 patch；
   - `:140-142`：开 `smt_lightweight_update_sleep_after_block_allocation` 后台跑 `UPDATE`，仅 `sleep 1` 就插新行 `id=100`，若 `UPDATE` 启动 > 1s 才分配块号，新行会被误算进 `UPDATE` 导致 `:146` 误报。
7. **`test/step7-partition/step7_test.sh:329-331`**
   - 开 `smt_merge_task_sleep_in_prepare` 后台跑 `OPTIMIZE`，仅 `sleep 1.5` 就发 `DROP PART`，若 1.5 秒内未进 prepare 拿锁则不会报 `PART_IS_TEMPORARILY_LOCKED`。
8. **`test/step2-engine/step2_test.sh:109` 与 `test/fix-batch/fix1_test.sh:48`**
   - `kill -STOP $KP` 后裸 `sleep 12` 直接查 `is_readonly = 1`（`session_timeout_ms = 6000`，默认会话检查周期 10s）；8 核下若刚好错过一次周期且无前台操作触发探测，12s 边界较紧（对比 `step7_test.sh:337` 使用 `wait_eq ... 1 30`）。
9. **`test/fix-full/fixfull_test.sh:224-247`**
   - 配置热重载与 Keeper 切端口依赖固定 `sleep 8 / 15 / 15 / 10`，8 核高负载下重连/重载略慢于 10–15s 时可能偶发误报。
10. **`test/step5-deletion/step5_test.sh:124` 与 `test/step6-merge-b/step6_test.sh:172, 183`**
    - `step5:124` 裸 `sleep 4` 等 `PartsKiller` 记到锁冲突；`step6:172`（3 server + Keeper 争 8 核）暂停协调者 3s、`:183` 每 1.5s 删一次协调者节点并发写 144 块，若 8 核下合并不够快可能逼近 `wait_merged` 90s。
11. **`test/step2-engine/run_all.sh:10-23` 的整脚本总 `timeout`**
    - 8 核下每个测试内大量串行 `clickhouse client` 冷启动与 MinIO 请求叠加，单脚本耗时预计较 120 核明显拉长（【推断】），其中 `fix1_test.sh`（1500s）、`step8_test.sh`（1800s，含 400+120+120 次串行 client 写）、`step12_test.sh`（2400s）和 `SMT_BLOBS=1` 六组（各 1800s）最可能逼近外层 `timeout`。建议跑 Colab 时优先单脚本观察真实耗时再串行全跑。
