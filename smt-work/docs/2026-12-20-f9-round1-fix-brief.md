# F9 代码审查第 1 轮修改清单（2026-12-20）

用户已批准修改官方数据库文件（范围：`src/Databases/` 下加只读的“数据库启动状态”查询，包在 `CLICKHOUSE_CLOUD` 里）。
采用较小版本（agy `review-agy-f9-m1-final3.md`；openai `review-openai-f9-m1-final2.md` 提出、他 final3 也接受过五组版，但 SMT 只跑在 Atomic/Replicated 库上，Overlay 只在 clickhouse-local 用，选 4 文件最小改动）：
只改 `src/Databases/DatabaseAtomic.{h,cpp}` 和 `src/Databases/DatabaseReplicated.{h,cpp}`。

## 1. 官方数据库文件改动（M1 的库级就绪判断）

- `DatabaseAtomic.h` public：`[[nodiscard]] virtual std::optional<LoadStatus> getDatabaseStartupStatus() const;`（可包 `#if CLICKHOUSE_CLOUD`，头与实现一致）；protected 加 `static std::optional<LoadStatus> getStartupTaskStatus(const LoadTaskPtr & task);`。
- `DatabaseAtomic.cpp`：
  ```cpp
  std::optional<LoadStatus> DatabaseAtomic::getStartupTaskStatus(const LoadTaskPtr & task)
  {
      if (!task || task->goals().empty())
          return std::nullopt;
      bool has_pending = false;
      for (const auto & job : task->goals())
      {
          switch (job->status())
          {
              case LoadStatus::OK: break;
              case LoadStatus::PENDING: has_pending = true; break;
              case LoadStatus::FAILED: return LoadStatus::FAILED;
              case LoadStatus::CANCELED: return LoadStatus::CANCELED;
          }
      }
      return has_pending ? LoadStatus::PENDING : LoadStatus::OK;
  }
  std::optional<LoadStatus> DatabaseAtomic::getDatabaseStartupStatus() const
  {
      LoadTaskPtr task;
      { std::scoped_lock lock(mutex); task = startup_atomic_database_task; }
      return getStartupTaskStatus(task);
  }
  ```
- `DatabaseReplicated.h` public 加 `std::optional<LoadStatus> getDatabaseStartupStatus() const override;`（不改现有 private waitDatabaseStarted 的可见性）；`DatabaseReplicated.cpp` 同样在 mutex 下拷贝 `startup_replicated_database_task`，放锁后调用 `DatabaseAtomic::getStartupTaskStatus(task)`。
- 锁：只在库 mutex 下取指针，放锁后读 `task->goals()` / `job->status()`。
- SMT 侧调用先 `typeid_cast<const DatabaseReplicated *>` 再 `typeid_cast<const DatabaseAtomic *>`（精确类型白名单；不匹配的类型打清晰日志走失败退避，不放行）。
- 记入官方文件改动台账。

## 2. M1 延后激活（`review-agy-f9-m1-final2.md` 第三节 + `review-openai-f9-m1-final3.md` 第 3 节）

- `RestartingThread` 区分三种启动结果：`Started` / `WaitDatabaseStartup` / `Failed`。
  - `waiting_for_database_startup` 置位后，`runImpl()`/`tryStartup()` 顶部先非阻塞查 `DatabaseCatalog::instance().tryGetDatabase(db_name)` 的 `getDatabaseStartupStatus()`：
    - `PENDING` → 返回 `WaitDatabaseStartup`：固定 100 ms 重调，**0 次 Keeper 读、不重连 `setZooKeeper()`、不推高 `consecutive_check_failures`**。
    - `FAILED` / `CANCELED` / `std::nullopt` / 库不存在 / 非白名单类型 → 清标志，按 `Failed` 走现有指数退避，打清晰日志。
    - `OK` → 清标志，继续正常流程重读 Keeper。
  - `run()`：`WaitDatabaseStartup` 用 `task->scheduleAfter(100)`（不计失败）；`first_time` 照常置 `ReadonlyReplica` 指标、`startup_event.set(); first_time = false;`。
- `loadReplicaFromKeeper(zk, bool allow_structure_replace)`：
  - 构造调用传 `false`；`tryStartup()` 传 `!first_time`。
  - 读 `replica_stat`（已有）与 `replicas/<r>/metadata_version` 的 `version_stat`（同一次 tryGet 取 stat），都传给 `restoreMetadataVersionAfterRestart`。
  - 需要落盘替换 `.sql` 时：`!allow_structure_replace` → 返回 `WaitDatabaseStartup`（不改内存版本、不写 Keeper、不激活、不置 `parts_loaded_once=true`）；`allow_structure_replace` 时再非阻塞查所属库状态：`PENDING` → 置 `waiting_for_database_startup` 返回 `WaitDatabaseStartup`；`FAILED/CANCELED/nullopt/非白名单` → 返回 `Failed`；只有 `OK` 才调 `applyStructureVersion`。落盘前复核未停机、仍指向同一库对象和表身份。
  - `setSharedPathOnDisk(path_on_disk)` 移到恢复验证通过之后（`:657` 附近）；`SharedMergeTreePartitionCommands.cpp:1314-1322` 跨表来源检查补 `source_smt->arePartsLoadedOnce()`。
- 恢复决策（`restoreMetadataVersionAfterRestart`，在 `apply_structure_mutex` 下）：
  - 先 `update(zookeeper, {})`；锁内取**值快照** `{SharedMergeTreeMutationEntryPtr entry; bool is_done;}`，锁外不读 `status->is_done`；Keeper I/O 不持状态锁。
  - 一致读取公共 `metadata` + `columns`（read 前后 czxid+version 一致）。
  - `earlier_unfinished`（存在 `alter_version <= L` 且 `!is_done && !is_killed` 的 ALTER）：
    - 若存在 `alter_version == L` 且 `!metadata_str.empty()` 的条目：本地结构与之匹配 → 证实为 L，按 L 继续；不匹配 → 目标 `T = L`（用该条目的完整 metadata_str/columns_str 替换）。
    - 若只有 `< L` 的未完成条目 → 保持 L，按 L 继续（不等待 H）。
  - `!earlier_unfinished`：按 `alter_version` 从低到高在 `(L,H]` 带 metadata_str 条目里找第一个匹配 → 取该版本；遇第一条未完成且未杀的 ALTER（`v_stop`），比对完它本身即停（不再比更高条目和最新结构）；未匹配且未停 → 再比 Keeper 最新 `(H, latest_metadata_str, latest_columns_str)`。
    - 匹配到（`matched`）→ 设内存版本 = 匹配版本，走 M2 条件补写（若高于 L）。
    - 没匹配（`matched=false`）：**不得再标 L 放写**。求可达目标 `T`：`stopped_at_unfinished` → `T = v_stop`（其 metadata_str 为空则视为缺必要历史，返回失败/重试，不跳到 H）；否则 `T = (H, latest)`。需要替换时走上面的 `allow_structure_replace` / 库就绪门。替换用 `applyStructureVersion(T.version, T.metadata_str, T.columns_str, force 参数)`：保留“当前版本 > 目标版本”防倒退，只允许 `==` 放行（`T == L` 时也要能落盘）。
  - 本地已是 T 但上一轮 Keeper 发布失败的出口：下一轮确认本地匹配且补写成功后要能正常激活，不得卡死（不依赖再进 `applyStructureVersion`）。
  - 证明并发布 T 后：走原有激活、首次完整加载、`parts_loaded_once=true`、开放读写、启动后台任务。**不等 T 的数据阶段完成**（唯一在线副本要能跑 M1）；已加载过的会话重启不重置 `parts_loaded_once`，失败不把内存里原有可读快照改成猜测版本。
  - 不新增线程、Keeper 节点、写入登记。

## 3. M2 恢复补写的 CAS（`review-openai-f9-code-1.md` M2 + agy 回复 M2）

- 恢复补写/发布 multi 同一批里加：
  - `CheckStat(replica_path, -1, replica_stat.czxid)`（副本实例）；
  - `CheckStat(replica_path / "metadata_version", version_stat.version, version_stat.czxid)`（版本节点实例和版本）。
  - 已有 per-replica metadata/columns 镜像同批写。
- 冲突（ZBADVERSION/ZNONODE/结果未知）不无条件覆盖、不开放写；重新取同一实例及新值、交重启流程有界退避。
- 正常 `applyStructureVersion` 后的发布也带上副本实例 `CheckStat(replica_path, -1, replica_czxid)`（能做就做）。
- 写入端（两家建议/随 M2 一起做）：`SharedMergeTreeSink.cpp` 提交 multi 的 `CheckStat` 第三参由 `-1` 改 `replica_metadata->second.czxid`；`SharedMergeTreeSinkPatch.cpp` 改 `replica_metadata_stat.czxid`；`ZBADVERSION` 重读时新 stat 的 `czxid` 变了 → 按已拒绝退出/失败重试，不当同一节点刷新接受。

## 4. M3 恢复快照锁外读（`review-openai-f9-code-1.md` M3 + agy 回复）

- `restoreMetadataVersionAfterRestart` 入口加 `std::lock_guard apply_lock(apply_structure_mutex);`。
- 锁内把候选 ALTER 拷成值快照 `{SharedMergeTreeMutationEntryPtr entry; bool is_done;}`，锁外只读快照的 `is_done`；`entry` 创建后不可变。
- 不持 mutation 状态锁做 Keeper I/O。

## 5. M4 重试边界与错误分类（`review-openai-f9-code-1.md` M4 + agy 回复）

- 普通 INSERT（`SharedMergeTreeSink.cpp:875-880`）：结构护栏重试用尽时同时 `retries_ctl.stopRetries();`（或直接抛出精确异常），不让外层 `ZooKeeperRetries` 再发下一轮；外层 `catch` 因 `state.publish == NotSent` 照常清理锁、注册、盘事务。
- 补丁（`SharedMergeTreeSinkPatch.cpp:358-370`）：`code == ZBADVERSION && failed_idx == metadata_check_idx` 时**先无条件重读** `replicas/<r>/metadata_version`：
  - 值 `> holder.metadata_version`（或 czxid 变化）→ 立即 `abort_for_structure_change()` 抛指定 ABORTED（不重算）。预算 `insert_keeper_max_retries == 0` 或最后一次重发撞升版时也要这样分类，不能落到 ZBADVERSION。
  - 仍 `<=` 且需要重发时才检查 `++structure_guard_retries > max_retries`（超限则清理对象并抛出/停止）。
- 补丁分区冲突重算前（`:488`，`remove_uncommitted_parts()` 之后、`retryLightweightUpdateOnce` 之前）：复核 `replicas/<r>/metadata_version > holder.metadata_version` → 直接 `throwStructureChangedDuringInsert()`，不按新结构重算旧 UPDATE。
- 失败结果未知（MaybeSent）先按 memo 消歧的现有逻辑不变。

## 6. 故障点：零改官方 `FailPoint.cpp`

- 撤销 `src/Common/FailPoint.cpp` 两处新增 `ONCE(...)`，该文件恢复 0 改动。
- `smt_create_replica_sleep_before_registration` → 改用官方已注册的 `FailPoints::smt_sleep_in_constructor`（在 `StorageSharedMergeTree.cpp` 原来位置触发，声明 extern；位置不变：严格校验后、注册 multi 前）。
- `smt_lightweight_update_sleep_before_publish` → 在 `SharedMergeTreeSinkPatch.cpp` 原位置改用官方已注册的 `FailPoints::smt_add_part_sleep_after_add_before_commit`（`SharedMergeTreeSink.cpp:672` 已在用；盘层已提交、Keeper 发布前）。
- 不要挪用 `smt_lightweight_update_sleep_after_block_allocation`。
- 测试：`fixfull_test.sh` 改故障点名；补丁节增加断言：暂停期间磁盘已有 patch 目录、表中尚无 patch；升版后指定 ABORTED、原值不变、目录消失。新副本注册节同样改名并核命中。

## 7. 测试补强

- **M1 回归**：`L=0`，本地 `.sql` 为未记录的纯结构中间版 v2（v1 DROP a，v2 纯 ADD 同名 a），Keeper `H=3`（再 ADD z），压住首次追赶前窗口：猜测版本期间 INSERT/补丁/读取/后台合并不能用旧版；追上后写新 `a=77`，读回 77 不是默认值，旧 `a` 不复活。
- **M1 未完成截停**：唯一在线副本，`L < v_stop < H` 与 `L = v_stop < H`，STOP MERGES 时应用到 v_stop 后即可读写；恢复合并后才到 H。
- **M1 补写失败再恢复**：落盘成功、首次 publish 失败后，只靠补写也能解除等待，节点不倒退、不重复 Set。
- **M1 死锁/调度**：`async_load_databases=1`、同库多表、受限调度槽、运行中 ATTACH DATABASE、停机（能做到多少做多少，写清没覆盖的）。
- **M4**：`insert_keeper_max_retries=0` 与 `=1` 下，普通 INSERT 与补丁遇结构升版都精确返回指定 ABORTED 文案、不超额发送、不留对象/锁。
- 恢复现有用例：`kc set` 退出码、限定表和本次启动日志、`v0` 不匹配 `v_stop` 却匹配 `v2` 时不得越过 `v_stop`。
- 训练：不能靠固定 sleep 证明命中（注释说明）。

## 8. 文档

- 计划文件追加“十八、F9 代码审查第 1 轮修改记录”（改了什么 文件:函数、和计划不同之处、测试结果）；把第十一/十三节“仍不一致标节点值”的旧兜底措辞更新为延后激活到目标 T 的规则。
- 设计稿、偏离总账同步（撤销旧第 8 条 / O4-4 已在第十七节做过；新增：写入恰跨本副本结构切换报可重试 ABORTED；官方文件改动台账加 `MergeTreeData.{h,cpp}`、`DatabaseAtomic.{h,cpp}`、`DatabaseReplicated.{h,cpp}`，标【推断】小挂接，用户 2026-12-20 批准）。
- 不提交、不推送。

## 9. 改完测试

重编后跑：fixfull、step2、step4–step12、官方 stateless 受影响测试（同上次清单）。全量 run_all.sh 和全量 stateless 等复审放行后再跑。
