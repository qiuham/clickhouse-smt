# F9 第 3 轮代码复审报告（agy）

- **审查时间**：2026-12-22
- **代码基准**：`/home/ham/work-clickhouse-smt/ClickHouse-official`，分支 `f9-r2`，`HEAD = 889d49023`（`git diff ae8442fdb HEAD`：11 文件 `+302/-254`，已核与 `docs/2026-12-22-f9-impl-r2.diff` 完全一致、`git diff --check` 通过）；测试脚本 `test/fix-full/fixfull_test.sh`（末尾 `rc9`、`rd`、`pm9` 三段）；修改记录 `docs/2026-12-20-full-project-fix-plan.md` 第十九节。
- **审查方式**：纯源码与脚本静态审查，未改源码、未提交、未推送；由于本轮尚未编译完成，已同步核查 11 个改动文件的头文件、类型、签名与 `-Wshadow` 编译风险。以下明确区分**已核实**与**推断**。

---

## 总结论：**不放行（2 项必须改，4 项建议）**

- **第 2 轮 2 条必须改均已正确修复**（`partial_shutdown_event` 自锁已消除；`SinkPatch` 漏删与误删已由 `SCOPE_EXIT` + `remove_on_exit` + `SharedMergeTreePublishMemo` 闭环）。
- **静态编译检查未发现编译错误**（以实际编译结果为准）。
- **本轮新增 2 项阻塞问题（必须改）**：
  1. **代码（必须改 #1）**：`SharedMergeTreePartsUpdater::run()`（`SharedMergeTreePartsUpdater.cpp:184`）忽略了 `storage.mutations.applyStructure()` 新引入的 `bool` 返回值。当 `DatabaseReplicated::canExecuteReplicatedMetadataAlter()` 返回 `false` 时，`PartsUpdater` 不做退避重试，反而直接按 `shared_merge_tree_idle_parts_update_seconds`（默认 **3600 秒**）休眠，且 `metadata` watch 已被消耗，导致结构更新丢失重试长达 1 小时。
  2. **测试（必须改 #2）**：`test/fix-full/fixfull_test.sh:509`（`rd` 段）断言 `s1` 和 `s2` 日志均出现 `Trying to initialize replication`（`DatabaseReplicatedWorker.cpp:254`，级别为 `LOG_TRACE`），但 `server2.xml:2` 仍为 `debug` 级别（仅 `server1.xml` 被 `:224` 改成 `trace`），**`s2` 必然误报 `FAIL: expected [1|1] got [1|0]`**；且未等待异步 `DDLWorker` 完成初始化，存在竞态误报。
- **第 19 节对第 2 轮 S1–S6 的处理**：全部认可（**同意不改 S4**：已核 `SharedMergeTreeAlterMutations.cpp:559` 每次创建 ALTER 条目均写入非空 `metadata_str`，无空串写入路径）。

---

## 一、必须改（2 项）

### 1. 【必须改 · 代码，方面①】`SharedMergeTreePartsUpdater::run()` 忽略 `applyStructure()` 返回 `false`，`canExecuteReplicatedMetadataAlter() == false` 时丢失重试长达 1 小时

- **文件:行号**（已核实）：
  - `src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:181-205`
  - 关联：`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:1219-1312`（`applyStructure` / `applyStructureVersion` 返回 `false`）
  - 关联：`src/Databases/DatabaseReplicated.cpp:2775-2783`（`canExecuteReplicatedMetadataAlter()` 要求 `ddl_worker_initialized && ddl_worker->isCurrentlyActive()`）
- **触发序列**（已核实）：
  1. 表位于 `DatabaseReplicated` 中且 `parts_loaded_once == true`（例如首次激活后、`DDLWorker` 后台线程尚未跑完 `initializeReplication()`，或 `DDLWorker` 会话断线恢复中），此时 `database->canExecuteReplicatedMetadataAlter()` 返回 `false`。
  2. 另一副本执行 `ALTER TABLE`（例如纯结构 `ADD COLUMN`，写 `{table}/metadata`），触发本副本 `SharedMergeTreePartsUpdater::run()`。
  3. `PartsUpdater::run()` 在 `:175` 调用 `storage.mutations.update(zk, task->getWatchCallback())`，在新的 `metadata` / `mutations` 版本上重挂 watch（`SharedMergeTreeMutations.cpp:271-275`）。
  4. `:184` 调用 `storage.mutations.applyStructure(storage.getZooKeeper())`；内部因 `canExecuteReplicatedMetadataAlter() == false` 直接返回 `false`（不抛异常）。
  5. **`run()` 丢弃了该 `bool` 返回值**；随后 `complete == true` 且 `locks_released == true`，`:204` 将下次运行调度到 `shared_merge_tree_idle_parts_update_seconds * 1000`（默认 **3600 秒**）。
  6. 随后 `DDLWorker` 恢复活跃并不会唤醒 `SharedMergeTreePartsUpdater`，也没有新的 ALTER 触发 `metadata` watch → 本副本长达 1 小时不应用结构变更，`ALTER ... SETTINGS alter_sync = 2` 会在等待本副本 `metadata_version` 时卡到超时。
- **最小改法**：
  - 在 `src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:181-205` 接住 `applyStructure()` 返回值（抛出异常时同样视为未完成），未完成时走短退避重调而非 `idle_parts_update_seconds`：
    ```cpp
    bool structure_applied = false;
    try
    {
        structure_applied = storage.mutations.applyStructure(storage.getZooKeeper());
    }
    catch (...)
    {
        tryLogCurrentException(log, "Failed to apply the new structure of the table");
    }
    ...
    if (!complete)
        task->scheduleAfter((*settings)[MergeTreeSetting::shared_merge_tree_initial_parts_update_backoff_ms]);
    else if (!locks_released || !structure_applied)
        task->scheduleAfter((*settings)[MergeTreeSetting::shared_merge_tree_max_parts_update_backoff_ms]);
    else
        task->scheduleAfter((*settings)[MergeTreeSetting::shared_merge_tree_idle_parts_update_seconds] * 1000);
    ```

---

### 2. 【必须改 · 测试】`fixfull_test.sh` 的 `rd` 段断言 `LOG_TRACE` 日志且无轮询等待，在 `s2` 上必然误报 FAIL

- **文件:行号**（已核实）：
  - `test/fix-full/fixfull_test.sh:507-510`（及 `:224`）
  - 关联：`test/step2-engine/server2.xml:2`（`<level>debug</level>`）
  - 关联：`src/Databases/DatabaseReplicatedWorker.cpp:254`（`LOG_TRACE(log, "Trying to initialize replication: ...")`）、`:301`（`LOG_INFO(log, "Finishing replica initialization, ...")`）、`:314`（创建临时节点 `replicas/<r>/active`）
- **触发序列**（已核实）：
  1. `fixfull_test.sh:224` 仅对 `$CFG/server1.xml` 执行了 `sed -i 's#<level>debug</level>#<level>trace</level>#'`，`server2.xml` 保持 `<level>debug</level>`。
  2. `:509` 在 `s1` 和 `s2` 重启后立即检查 `rd_init s1 ... 'Trying to initialize replication'` 和 `rd_init s2 ... 'Trying to initialize replication'`。
  3. 该日志为 `LOG_TRACE`，**`$T/s2/server.log` 永远不会输出**，`:509` 100% 误报 `FAIL: expected [1|1] got [1|0]`。
  4. 即使改用 `LOG_INFO`，`:507` `SELECT z FROM rd.t` 成功只说明表可读，并不保证后台 `DDLWorker(rd)` 线程已完成 `initializeReplication()`，直接无轮询 `grep` 在 8 核环境下极易竞态误报（且提前检查 `:510` 的 `Replica seems to be lost` 也可能漏检尚未打印出的告警）。
- **最小改法**：
  - 在 `test/fix-full/fixfull_test.sh:507` 后，先用 `wait_eq` 等待 Keeper 节点 `/$SMT_RUN/rd/replicas/s1|r1/active` 与 `/$SMT_RUN/rd/replicas/s1|r2/active` 均出现（`DatabaseReplicatedWorker.cpp:314` 在 digest 校验完成且打印 `LOG_INFO("Finishing replica initialization...")` 之后才创建该节点），再把 `:509` 的关键字改为 `LOG_INFO` 级别的 `Finishing replica initialization`（或直接以两个 `active` 节点出现为准），最后断言 `:510` 的 `Replica seems to be lost` 为 `0|0`。
  - 顺手在 `:499` 后断言 `RD1`、`RD2` 均非空（防止路径查错时空串对比产生假通过）。

---

## 二、建议（4 项，非阻塞）

### S1. `SharedMergeTreeSinkPatch::onFinish` 分区冲突重算前提前释放 `patch_locks`（方面①）
- **文件:行号**（已核实）：`src/Storages/SharedMergeTree/SharedMergeTreeSinkPatch.cpp:471-476`。
- **说明**：`:473-474` 已释放 `holder.single` / `holder.all`（原分区 `Op::Update` 锁）并在 `:471` 删掉旧盘对象，但局部向量 `patch_locks`（`block_numbers/patch-.../block-...`）未在调用 `storage.retryLightweightUpdateOnce()` 前清空，导致旧补丁块号锁在整轮同步重算期间（甚至嵌套重试期间）一直挂在 Keeper，可能短暂阻塞并发 `DROP/FORGET PARTITION` 或 mutation 的 `checkDone`。
- **最小改法**：在 `:474` 旁加一行 `patch_locks.clear();`。

### S2. `SharedMergeTreeSinkPatch::onFinish` 桶关闭重选分支加显式重试上限（方面①）
- **文件:行号**（已核实）：`src/Storages/SharedMergeTree/SharedMergeTreeSinkPatch.cpp:432-436`。
- **说明**：`directory_retries` 与 `structure_guard_retries` 均有上限，仅 `else if (failed_idx == memo_check_idx)` 无计数上限。虽然同分钟内重选已关闭桶会由 `choose_memo_bucket()` 抛 `ABORTED` 退出，但在跨分钟边界或外部持续删改 `memo_ids` 桶的极端情况下仍缺少硬上限保护。
- **最小改法**：增加 `size_t memo_bucket_retries = 0;` 并在 `:432` 限制（如 `if (++memo_bucket_retries > 3) break;`）。

### S3. `pm9` 与 `rd` 测试收紧覆盖（测试质量）
- **文件:行号**（已核实）：`test/fix-full/fixfull_test.sh:514, 529`（`pm9`）及 `:492-511`（`rd`）。
- **说明**：
  1. `pm9` 未禁用后台 merge（未设 `max_bytes_to_merge_at_max_space_in_pool = 1`），`:529` 用 `-le "$PM9_OBJ"` 判断无泄漏：若后台 merge 恰好在 `:525` 与 `:529` 间清理掉 1 个旧 patch 目录，同时失败分支漏删 1 个目录，会互相抵消造成假通过。建议禁后台 merge 后直接核 `== "$PM9_OBJ"`。
  2. `rd` 目前只覆盖正常在线的后台 `applyStructureVersion`，未覆盖 `canExecuteReplicatedMetadataAlter() == false` 触发的延迟重试与重启恢复路径（可在重启前把 `r2` 的 `metadata_version` 压低模拟恢复）。

### S4. 长期备忘：`DatabaseReplicated` 下 `StorageSharedMergeTree::alter()` 未同步 `{db_zk}/metadata/<table>`（方面②，超出 F9 范围）
- **文件:行号**（已核实）：对照 `src/Storages/StorageReplicatedMergeTree.cpp:7140-7148` 与 `src/Storages/SharedMergeTree/SharedMergeTreeAlterMutations.cpp:545-625`。
- **说明**：本次 `applyStructureVersion` 正确更新了单副本 `replicas/<r>/digest`（`is_initial_query = false`），因此重启已有副本（`rd` 测试）不会报 digest 不一致；但 `StorageSharedMergeTree::alter()` 尚未把更新后的 CREATE 写回 `{db_zk}/metadata/<table>`。**【推断】** 若未来在 `DatabaseReplicated` 中对已 ALTER 过的 SMT 表新加第 3 个副本或触发 `recoverLostReplica()`，新副本从 `{db_zk}/metadata/<table>` 拉到的会是旧表结构。本项非 F9 引入，建议记入后续 `DatabaseReplicated` 适配清单。

---

## 三、逐项专项复核结果

### 1. 第 2 轮 2 条必须改复核
- **第 2 轮必须改 #1（`partial_shutdown_event` 永久自锁）**：**已修对，放行**。`SharedMergeTreeMutations.cpp:1130` 已去掉 `storage.partial_shutdown_event.tryWait(0)`，仅保留全停机检查 `storage.shutdown_called || storage.shutdown_prepared_called`。新增 `rc9` 测试精准验证了同进程 `SIGSTOP` 断线期间另一副本 ALTER、恢复后经 `replace_with_target` 自愈可写。
- **第 2 轮必须改 #2（`SinkPatch` 失败路径对象漏删与误删）**：**已修对，放行**。
  - `SharedMergeTreeSinkPatch.cpp:191-210` 建立 `remove_on_exit = true` + `SCOPE_EXIT`，单 part `removeSharedRecursive(false)` 逐条 `try/catch`；
  - `:383` 发送 `tryMultiNoThrow` 前先置 `remove_on_exit = false`，发送成功（`:385`）或进入未知结果分支（`:390`：`code != ZBADARGUMENTS && (!isUserError(code) || responses.empty())`）全程保持 `false`，绝不误删可能已发布对象；
  - 仅在 `memo.isCommitted(fenced)` 明确返回 `false`（`:415`）或确认 `ZBADARGUMENTS`/带响应的用户错误（`:420`）后才将 `remove_on_exit` 置 `true`；因此 `:438-453`（`ZNODEEXISTS` 后 `exists()` 抛异常）、`:428`（`structure_changed()`）、`:435`（`choose_memo_bucket()`）、`:380`（`check_size()`）任何异常都会经 `SCOPE_EXIT` 干净删除未提交对象，无漏删。

### 2. 三大重点专项核查
- **`SharedMergeTreeSinkPatch::onFinish` 第 2 阶段发送循环**：
  - `remove_on_exit` 状态机（`:191, 383, 415, 420`）：每一条正常/异常出口核对完毕，**无漏删、无误删**。
  - 结果未知判定（`:390-416`）：改用 `getZooKeeperAfterFence()` + `SharedMergeTreePublishMemo::isCommitted(fenced)`，彻底解决了此前按 patch 记录 `attempt` 判定时“已发布 patch 先被合并进 `outdated_parts` 导致误判”的隐患；无法判定时（异常或 `std::nullopt`）保持 `remove_on_exit == false` 并抛 `UNKNOWN_STATUS_OF_TRANSACTION`；明确未提交时置 `remove_on_exit = true` 抛 `KeeperException`。
  - 锁释放：`ZOK` / `*committed == true` 时 `finish_committed` 先 `markUpdateBlockNumbersUnlocked` + `patch_locks.assumeUnlocked()` 再加载；失败退出时 `~EphemeralLockInZooKeeper`（`patch_locks` 与 `holder.reset()`）自动释放（见 S1：仅分区冲突重算前建议提前 `patch_locks.clear()`）。
  - 桶关闭重选（`:432-436`）：仅在确认未应用后调用 `choose_memo_bucket()`，同分钟桶仍关闭则抛 `ABORTED` 并清理，跨分钟则开新桶重发（见 S2 建议加显式上限）。
- **共用 `SharedMergeTreePublishMemo` 对普通写入的影响**：**无行为改变，放行**。
  - 已逐行比对 `SharedMergeTreeSink.{h,cpp}` diff：`chooseBucket`、`addRequests`、`isCommitted`、`bucket_check_idx` 下标、报错码与重试控制逻辑与改前完全等价，仅复用结构体，补丁与普通写入共用 `{table}/memo_ids/<bucket>/<id>` 及同一套 `clearOldMemoIds` 清理协议。
- **`applyStructureVersion` 在 `DatabaseReplicated` 的事务与 `canExecuteReplicatedMetadataAlter`**：
  - **事务设计（放行）**：先检查 `database->canExecuteReplicatedMetadataAlter()`，再为 `DatabaseReplicated` 创建 `ZooKeeperMetadataTransaction(zookeeper, replicated->getZooKeeperPath(), /*is_initial_query=*/ false, "")`，交由 `DatabaseReplicated::commitAlterTable`（`:2765`）与 `DatabaseAtomic::commitAlterTable`（`:457`）原子提交 `digest` 后落盘 `.sql`；同时**刻意不照搬 RMT（`StorageReplicatedMergeTree.cpp:6776`）把 `replicas/<r>/metadata_version` 塞进该事务**，而是放在本地落盘之后单独 `publishReplicaMetadataVersion`，满足 SMT F9“节点版本绝不早于本地 `.sql`”的不变量，且落盘后崩溃重启可由 `restoreMetadataVersionAfterRestart` 补齐节点、不损 digest。
  - **四处调用方对返回 `false` 的处理**：
    1. `restoreMetadataVersionAfterRestart`（`SharedMergeTreeMutations.cpp:1135`）：返回 `Failed` → `RestartingThread` 指数退避（100ms..10s），**不空转、不丢重试**。
    2. `SharedMergeTreeRestartingThread::tryStartup`（`:263`）：返回 `Failed` → `RestartingThread` 指数退避，**不空转、不丢重试**。
    3. `SharedMergeTreeMutations::waitForMetadataVersion`（`:832`）：受 `checkWaitInterrupted` 与 `sleepForMilliseconds(200)` 节流轮询，**不空转、不丢重试**。
    4. `SharedMergeTreePartsUpdater::run`（`:184`）：**忽略返回值 → 丢重试长达 1 小时，列为必须改 #1**。

### 3. 本轮其余改动与编译静态核查
- **恢复读序与 `L >= H` 校验**（`SharedMergeTreeMutations.cpp:1059-1072`）：先一致读公共 `(metadata, columns)` 再 `update()`，且 `checkTableStructure` 返回版本与 `keeper_version` 不等时返回 `Failed` 重试，堵住了并发新 ALTER 漏看与错标窗口，**放行**。
- **`updateImpl` 不跳过损坏/报错的 mutation 条目**（`SharedMergeTreeMutations.cpp:293-325`）：照 `ReplicatedMergeTreeQueue::updateMutations` 仅跳过 `ZNONODE`，其他错误与 parse 异常直接抛出，避免未完成 ALTER 被当成不存在跳过，**放行**。
- **`replica_czxid` 并发写防护**（`StorageSharedMergeTree.cpp:662`）：仅首次为 0 时写入（早于 `parts_loaded_once` 置位），后续重连只校验不重复写，消除与 `applyStructure()` 读取的数据竞争，**放行**。
- **补丁冲突重算版本复核**（`SharedMergeTreeLightweightUpdate.cpp:290-293`、`SharedMergeTreeSinkPatch.cpp:469-470`）：重算前复核版本与 `czxid`，取到解释器真实快照后再核 `holder.metadata_version != first_metadata_version`，彻底堵住重算期间升版窗口，**放行**。
- **编译静态核查（已核实源码，未实编）**：
  - `DatabaseAtomic.h:3` / `DatabaseReplicated.h:6` 显式 `#include "config.h"`（同 `AccessControl.h:11`）；
  - `SharedMergeTreeMutations.cpp` 已补 `#include <Databases/DatabaseReplicated.h>`、`<Interpreters/DatabaseCatalog.h>`、`<Interpreters/DDLTask.h>`；`DatabaseReplicated::getZooKeeperPath()` 为 `public const`（`DatabaseReplicated.h:128`）；`ZooKeeperMetadataTransaction` 构造参数与 `applyStructureVersion` / `publishReplicaMetadataVersion` 全部调用方签名一致；
  - `SharedMergeTreeSink.h` / `.cpp` `SharedMergeTreePublishMemo` 声明与定义签名完全匹配；
  - `SharedMergeTreeSinkPatch.cpp` 已含 `<Storages/SharedMergeTree/SharedMergeTreeSink.h>`、`<base/scope_guard.h>`，`<algorithm>` 经 `IO/WriteBuffer.h` 传递包含，`getCurrentExceptionMessage` 可见，`failed_idx` 在循环内外为兄弟作用域无 `-Wshadow`。**未见明显编译错误（以实际编译结果为准）**。

### 4. 三段新测试专项评估（`test/fix-full/fixfull_test.sh:477-531`）
- **`rc9`（`:477-490`）**：**放行**。`SIGSTOP` 使 `s1` 会话过期 → `s2` 执行纯结构 ALTER 推到 `v1` → `SIGCONT` 触发 `partialShutdown()` + `restoreMetadataVersionAfterRestart` → `replace_with_target`（日志精确核到 `d.rc9`）→ 恢复可写，精准覆盖第 2 轮必须改 #1，超时余量（60–90s）充足，不易误报。
- **`rd`（`:492-511`）**：**不放行（见必须改 #2）**。`:509` 查 `LOG_TRACE` 日志在 `server2.xml` (`debug`) 上必挂，且无异步 `DDLWorker` 初始化完成等待。
- **`pm9`（`:513-530`）**：**基本放行（附 S3 建议）**。正确覆盖了补丁发布 `fail_after_op`（已提交丢回复 → memo 判已提交成功）与 `fail_before_op`（未发送 → memo 判未提交报错且清对象）两条核心路径，且 `choose_memo_bucket()` 位于 failpoint 设置之前，不会误消耗 failpoint；仅建议按 S3 禁用后台 merge 并将 `-le "$PM9_OBJ"` 改为 `== "$PM9_OBJ"`。

### 5. 三方面汇总
1. **① 逻辑漏洞和边界**：发现 1 处代码漏重试（必须改 #1：`PartsUpdater::run` 丢弃 `applyStructure()` 返回 `false`）和 1 处测试必挂（必须改 #2：`rd` 查 `LOG_TRACE` 且无等待），另列 S1/S2 两处防御建议。
2. **② 官方路径 vs 自造**：`canExecuteReplicatedMetadataAlter()`、`ZooKeeperMetadataTransaction`、`updateImpl` 遇错抛出均贴合 RMT 官方做法；`SharedMergeTreePublishMemo` 复用现有 `memo_ids` 机制无新路径、无自造官方接口。
3. **③ 照搬 RMT 是否不合 SMT**：`applyStructureVersion` 明确把 `publishReplicaMetadataVersion` 留在本地落盘之后而非照搬 RMT 放进 `ZooKeeperMetadataTransaction`，符合 SMT F9 不变量；无照搬做歪之处。
