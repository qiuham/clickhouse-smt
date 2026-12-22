# F9 M1 最终收敛方案（agy）

- **结论**：**我接受并采纳 openai 的延迟激活做法（保持 `is_readonly = true`、`parts_loaded_once = false`、不发布 `is_active`，由 `SharedMergeTreeRestartingThread` 后续轮次完成恢复后再激活）**，撤回我此前提出的 `structure_version_uncertain` 写入口拦阻方案。原因：openai 的做法不仅封住写，还同时封住了未证实版本期间的**错读**与后台写者启动，且不需在读写入口散落新标志位。
- 下面先逐一回答用户要求核对的两点，再给出两家可直接合入实施的**唯一最终步骤**。

---

## 一、对用户指定核对两点的回答

### 核对 ①：openai 的做法会不会被 `applyStructure` 的 `!parts_loaded_once` 保护跳过、变成死循环？

- **如果后续轮次直接调用现有的 `applyStructure()`（`SharedMergeTreeMutations.cpp:1106`），确实会死循环**——因为 `parts_loaded_once` 仍为 `false`，`applyStructure()` 第一行就会早退，导致下一轮 `tryStartup()` 再次看到未匹配、永远停在 readonly。
- **但原因与解法都很明确**：`M:1106` 的 `!parts_loaded_once` 本来只是“避免在首次 `startup()` 等待 `startup_event` 期间调 `DatabaseOrdinary::alterTable -> waitDatabaseStarted()` 死锁”的粗代理。openai 在 `review-openai-f9-code-1-reply.md:24` 也明确指出：**不能直接照调 `M:1106`，而应区分“首轮已返回启动方”与“已加载过分片”，在后续轮次直接走 `applyStructureVersion` 应用目标版本 `T`**。
- **更进一步的防线程池耗尽边界**：仅判 `!first_time` 仍有一个小隐患——如果同库有数十张表同时需要延迟恢复，它们在 `startup()` 返回后立即在后台调 `DatabaseOrdinary::alterTable -> waitDatabaseStarted()`，可能占满 `BackgroundSchedulePool` 导致同库其他表的首轮激活任务被饿死。因此将恢复替换的放行条件定为：
  > **`allow_structure_replace = !first_time && storage.getContext()->isServerCompletelyStarted()`**
  - 构造期（`StorageSharedMergeTree.cpp:264`）：传 `false`，绝不调 `alterTable`；
  - 首轮激活（`first_time == true`，`startup()` 正等 `startup_event`）：传 `false`，立即返回并设 `startup_event.set(); first_time = false;`；
  - 建库启动收尾期间（`!isServerCompletelyStarted()`）：传 `false`，非阻塞返回并固定 `100ms` 重调（不累计指数退避），不占线程池；
  - 服务器启动完成后（`!first_time && isServerCompletelyStarted()`，涵盖启动后第 2 轮、运行时 `ATTACH TABLE` 的第 2 轮，以及 `SYSTEM RESTART REPLICA`/会话过期的首轮）：传 `true`，直接调 `applyStructureVersion` 落盘 `T` + CAS 补写，随后立刻走 `activateReplica()` → `parts_updater.updateFromKeeper(true)` → `parts_loaded_once = true` → `setNotReadonly()`，**完全不会死循环、也不会提前把 `parts_loaded_once` 设成 `true`**。

### 核对 ②：我的做法里 `applyStructure` 从 `L` 追赶能否得到正确结构和列身份？以及未完成 ALTER 截停时是否仍开放读写？

1. **结构与列身份（两种做法共用 `applyStructureVersion`）**：
   - `applyStructureVersion`（`SharedMergeTreeMutations.cpp:1176-1213`）**不是**按步骤重放 `v1/v2` 的 DDL，而是用目标版本 `T` 的完整 `(metadata_str_T, columns_str_T)` 计算当前本地结构到 `T` 的全量 `diff`，由 `StorageSharedMergeTree::setTableStructure`（`SharedMergeTreeAlterMutations.cpp:105-134`）整份替换本地 `.sql` 并将 `metadata_version` 置为 `T`。
   - 因此即使本地 `.sql` 实际停在未记录的纯结构中间版 `v2 (id, a)`，追到 `T = v3 (id, a, z)` 后得到的是完全精确的 `v3` 结构与版本号 `3`；且由于未证实期间拒绝写入，新写入分片必带 `part_metadata_version = 3 > v1 (1)`，不会被误套 `v1 DROP a`，列身份完全正确。
   - **但我的旧方案存在一个隐藏读洞**：旧方案已激活并置 `parts_loaded_once = true`、仅拦 `write()`/`updateLightweight()`，在首轮 `parts_updater` 完成 `applyStructure` 前的窗口里，本副本已用猜测版本 `L=0` 开放 `SELECT` 和 `merge_worker`——若旧 `v0` 分片含被 `v1 DROP` 的旧 `a=10`，窗口内 `SELECT` 因 `params.metadata_version = 0` 会漏套 `v1 DROP a` 而把已删除的旧值 `10` 读出来。**采纳 openai 的延迟激活后，该读洞与后台写者风险一并彻底消除**。
2. **未完成 ALTER 截停时是否开放读写**：
   - **情形 A（未完成 ALTER `v_stop` 满足 `L < v_stop <= H`）**：目标 `T = v_stop`（不越过 `v_stop` 跳到 `H`）。在 `allow_structure_replace == true` 轮次，直接调用 `applyStructureVersion` 把本地 `.sql` 落到 `v_stop` 并 CAS 补写节点为 `v_stop`，**不等 `v_stop` 的数据阶段完成**即刻继续激活、加载分片、开放读写并启动 `merge_worker` 去执行 `v_stop` 的数据变更。因此单在线副本不会饿死，既不跳版本也不卡死读写。
   - **情形 B（存在未完成 ALTER 满足 `alter_version <= L`，即 `earlier_unfinished == true`）**：已核全仓 `setTableStructure` 唯一调用点为 `applyStructureVersion`（`SharedMergeTreeMutations.cpp:1204`），而 `applyStructure`（`:1154-1158`）遇到 `<= local_version` 的未完成 ALTER 绝不推进，故 `.sql` 正常情况下只能停在 `L`。若存在 `alter_version == L` 且 `metadata_str` 非空的未完成条目，核对本地结构是否与之匹配：匹配则直接证实为 `L` 并立即激活开放读写；不匹配则置 `T = L`（用该条目的 `metadata_str/columns_str` 替换后激活）。若仅存在 `< L` 的未完成条目而无 `== L` 条目，保守保持 `L` 并立即激活（不等待 `H`）。

---

## 二、M1 唯一最终落地步骤（合并 M2、M3 约束）

1. **接口调整**：
   - `StorageSharedMergeTree::loadReplicaFromKeeper(const zkutil::ZooKeeperPtr & zookeeper, bool allow_structure_replace)`：
     - 构造函数 `StorageSharedMergeTree.cpp:264` 传 `allow_structure_replace = false`；
     - `SharedMergeTreeRestartingThread::tryStartup()`（`SharedMergeTreeRestartingThread.cpp:222`）传 `allow_structure_replace = !first_time && storage.getContext()->isServerCompletelyStarted()`。
   - `loadReplicaFromKeeper` 读取 `replica_stat`（`:603`）与 `replicas/<r>/metadata_version` 的 `version_stat`（`:643`），当 `replica_version >= 0 && replica_version < keeper_metadata_stat.version` 时调用 `mutations.restoreMetadataVersionAfterRestart(..., replica_stat.czxid, version_stat, allow_structure_replace)`，返回 `bool resolved`；返回 `false` 时 `loadReplicaFromKeeper` 返回 `std::nullopt`（不赋 `has_metadata_in_zookeeper`、不激活）。
   - `SharedMergeTreeRestartingThread::run()` 若本次失败是因为等待 `allow_structure_replace`（`!isServerCompletelyStarted()` 或首轮延后），按固定 `100ms` 重新调度而不推高 `consecutive_check_failures` 指数退避，同时正常在 `:129-135` 触发 `startup_event.set(); first_time = false;`。
2. **`restoreMetadataVersionAfterRestart` 完整逻辑**（`SharedMergeTreeMutations.cpp:1026-1098`）：
   - **串行与锁安全（含 M3）**：入口加 `std::lock_guard apply_lock(apply_structure_mutex);`；先 `update(zookeeper, {})`；在 `mutex` 内将候选 ALTER 拷贝为**值快照** `{SharedMergeTreeMutationEntryPtr entry; bool is_done;}`（锁外绝不读 `status->is_done`），按 `alter_version` 升序排列。
   - **求匹配或本轮可达目标 `T`**：
     1. 检查是否存在 `alter_version <= replica_version && !is_done && !is_killed`（`earlier_unfinished`）：
        - 若存在 `alter_version == replica_version` 且 `!metadata_str.empty()` 的条目：匹配本地结构则直接证明 `restored_version = replica_version`（无需写 Keeper、无需延后，返回 `true`）；否则记目标 `T = (replica_version, entry.metadata_str, entry.columns_str)` 进入替换分支。
        - 若仅有 `< replica_version` 的未完成条目：本地无法越过 `L`，设 `restored_version = replica_version`（返回 `true`）。
     2. 若 `!earlier_unfinished`：按既有规则从低到高比对 `(replica_version, keeper_version]` 内条目（首次匹配即停；遇到首个未完成未 killed 的 `v_stop`，比对它自身后立即记 `stopped_at_unfinished = true` 并 `break`）；若未匹配且 `!stopped_at_unfinished`，再比对 Keeper 最新 `(keeper_version, latest_metadata_str, latest_columns_str)`。
        - **匹配成功（`matched == true`）**：设内存版本为 `restored_version`，调用带 **M2 CAS 条件**的 `publishReplicaMetadataVersion`（同 multi 核 `replica_path` 的 `replica_stat.czxid`、`metadata_version` 的 `(version_stat.version, version_stat.czxid)` 及 `!exists(is_active)`——可用 `makeCheckRequest` 或延后到 `activateReplica` 之后/同条件，冲突抛异常重试），返回 `true`。
        - **匹配失败（`matched == false`）**：确定本轮可达目标 `T`：若 `stopped_at_unfinished` 则 `T = v_stop`（其 `metadata_str` 若为空则视为缺失必要历史、返回 `false` 退避重试），否则 `T = (keeper_version, latest_metadata_str, latest_columns_str)`。进入替换分支：
          - 若 `!allow_structure_replace`：不改 `in_memory_metadata`、不写 Keeper，直接返回 `false`（保持 readonly、`parts_loaded_once = false`、无 `is_active`）。
          - 若 `allow_structure_replace == true`：调用 `applyStructureVersion(zookeeper, T.version, T.metadata_str, T.columns_str, /*force_replace=*/ true, recovery_cas_cond)`（注意 `force_replace = true` 绕过 `:1195` 的 `current_metadata->getMetadataVersion() >= version` 早退，确保 `T == L` 或初值 `0` 同样落盘替换），落盘本地 `.sql` 并 CAS 补写 `replicas/<r>/metadata_version = T.version`，成功后返回 `true`。
3. **不新增线程、不新增 Keeper 节点、不新增写入登记、不提前置 `parts_loaded_once = true`**。
4. **配套修正计划正文**：将 `docs/2026-12-20-full-project-fix-plan.md` 第十一/十三节中“仍不一致标节点值”的措辞同步替换为上述延迟替换到可达目标 `T` 的规则；测试补覆盖 `L=0` + 本地纯结构中间版 `v2 (id, a)` + `H=3` 写入新 `a=77` 与单在线副本未完成 `v_stop` 激活两条场景。
