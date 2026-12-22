# 第 3 步虚拟分片更新代码审查（agy，第 1 轮）+ 第 2 步第十四节复核

审查对象：`VirtualParts.{h,cpp}`、`SharedMergeTreePartsUpdater.{h,cpp}`、`StorageSystemVirtualParts.{h,cpp}`、`StorageSharedMergeTree.cpp` 相关部分，官方文件改动 `InterpreterSystemQuery.cpp`（+22）、`attachSystemTables.cpp`（+7）；以及第 2 步实现报告第十四节对应的 `StorageSharedMergeTree.cpp` 改动。  
依据：设计稿第八稿第 3、5.4、5.10、5.13、7、11 节及官方源码/测试痕迹。只读审查，未改代码。

---

## 一、第 3 步必须改

### M1. `SharedMergeTreePartsUpdater.cpp:193-214`：`exists(partition_paths)` 未分批且吞掉非 `ZNONODE` 错误
- **问题 1（未分批）**：`L196` 一次性对全部 `partition_paths` 发 `zookeeper->exists(partition_paths)`，未按 `read_batch`（`keeper_multiread_batch_size`）分页；分区数大时可能撞 Keeper 单次请求上限。
- **问题 2（吞掉硬件错并误计缓存命中）**：`L201` `if (stats[i].error != Coordination::Error::ZOK) continue;` 把硬件错误和其它异常错误与 `ZNONODE` 一律静默跳过，并在 `L211/L213` 计入 `PartitionsFromCache` / `FullyCached`。
- **改法**：按 `read_batch` 分页调用 `exists`；仅 `ZNONODE` 跳过（并按需标记 `incomplete` 以便在 `SYNC` 下重列），其余非 `ZOK` 错误抛 `KeeperException`；`from_cache` 显式计数，不用 `partitions.size() - changed.size()`。

### M2. `SharedMergeTreePartsUpdater.cpp:62-91, 217-236` & `SharedMergeTreeRestartingThread.cpp:152-154` & `StorageSharedMergeTree.cpp:1066-1069`：`incomplete` 分区被直接跳过，`SYNC REPLICA` 与首次激活可能返回残缺视图
- **问题**：当某分区在 `readPartition` 期间有并发写入导致前后 stat 不一致（返回 `std::nullopt`）时，`L226` 只设 `incomplete = true` 并 `L236` `task->scheduleAfter(0)` 就正常返回：
  1. `SYSTEM SYNC REPLICA`（默认 / `LIGHTWEIGHT` / `STRICT` / `PULL`）跳过该活跃分区后直接返回 `OK`，调用方看到的仍是旧数据。
  2. `SharedMergeTreeRestartingThread::tryStartup()`（`:152-154`）调 `updateFromKeeper(/*force=*/ true)` 跳过该分区后直接置 `parts_loaded_once = true`，令随后 `SELECT` 读到缺失整个分区的半张表。
  3. 当 `SYSTEM STOP VIRTUAL PARTS UPDATE` 生效时执行 `SYNC REPLICA PULL`，`L236` 调度的后台任务会被 `update_blocker` 拦截，跳过的一段永远不会补读。
- **改法**：在 `updateVirtualParts()` 中对因并发改动导致 stat 不一致的分区（仍存在时）做有界内联重试（检查查询超时/停表事件）；`force` 模式（`SYNC REPLICA`、`PULL`、`tryStartup`）下若重试耗尽仍未读到一致快照，应抛错而不是静默返回成功。

### M3. `SharedMergeTreePartsUpdater.cpp:120-124, 277-291, 353-362` & `SharedMergeTreeSink.cpp:906-907`：本机提交保护（`local_commits`）存在竞态、新分区误撤活分片和内存泄漏
1. **先提交后登记竞态（`SharedMergeTreeSink.cpp:906-907`）**：`L906` `transaction.commit()` 先把分片变成 `Active`，`L907` 才调 `noteLocalCommit(part->name)`。若两行之间 `catchUpLocally()` 扫描到该 `Active` 分片，查 `local_commits` 为空，会用旧的 `virtual_parts` 把刚提交的分片直接撤成 `Outdated`！**改法**：在 `transaction.commit()` **之前**调用 `noteLocalCommit(part->name)`。
2. **新分区 `incomplete` 时误撤刚提交分片（`SharedMergeTreePartsUpdater.cpp:286-288`）**：向一个尚不在 `virtual_parts` 的新分区写入并本地提交后，`local_commits[p_0_0_0] = 1`。下一轮 `rounds_started` 升为 `2`，若该新分区因并发写入在 `readPartition` 中 `incomplete`（仍不在 `all_partitions`），`L286` 回退取 `read_round = rounds_started.load() = 2 > 1`，直接把刚提交的 `p_0_0_0` 判为过期并撤成 `Outdated`！**改法**：记录本轮 `incomplete` 的分区集合，第二段绝不对 `incomplete` 分区执行移除；且 `partition == nullptr` 时不得用 `rounds_started` 充当已核实轮次，仅当某轮完整列举确认该分区确实不存在（且非 `incomplete`）时才推进该分区的确认轮次。
3. **`local_commits` 内存泄漏（`L355-362`）**：当前仅在 `partition != all_partitions.end()` 且 `verified_round > commit_round` 时删除条目；分区被删后对应条目永远留在 `local_commits` 中。应同时清理已不在 `local_by_partition` 的条目（或经完整列表确认分区不存在的旧条目）。

### M4. `SharedMergeTreePartsUpdater.cpp:161, 167, 323, 333-339`：二段锁过粗使“旧拉取不复活”校验成死代码，且单分片拉取失败会饿死全表
1. **防复活校验失效 + 阻塞 `PULL`（`L161, 167, 333-339`）**：`round_mutex` 横跨一段 `updateVirtualParts()` 和二段 `catchUpLocally()`（含全部 S3/Keeper 读盘加载），且 `pullVirtualParts()` 也抢同一把锁。结果在 `catchUpLocally()` 执行期间没有任何线程能改 `virtual_parts`，`L333-339` 的 `current->stat.czxid != partition->stat.czxid` 永远为假（死代码）；同时慢分片加载会全程阻塞 `SYNC REPLICA PULL` 与 watch 触发的一段更新。且 `L334` 仅判 `if (partition && ...)`，未覆盖 `partition == nullptr` 期间新分区实例出现的反向场景。
   - **改法**：拆开一段锁（`update_mutex`）与二段锁（`catchup_mutex`），允许二段做盘/S3 加载期间一段响应 watch / `PULL` 推进 `virtual_parts`；二段切换前核对 `current` 与本次快照的实例（含 `partition != nullptr` 时 `current && current->stat.czxid == partition->stat.czxid`，以及 `partition == nullptr` 时 `!current`），不符则放弃本分区切换并重跑。
2. **单分片消失/加载失败拖垮全表（`L323`）**：若某分区的一个分片在一段与二段之间被合并/删掉导致 `loadSharedPartObject` 抛 `FILE_DOESNT_EXIST`，异常会直接中断后续所有健康分区的更新并拖入指数退避。
   - **改法**：按分区捕获加载异常（该分区保持原子性不切换、记录并调度立刻重读，但继续推进其它健康分区；`SYNC REPLICA` 模式下将失败抛出或重试）。

---

## 二、建议与官方文件改动评估

1. **S1（`StorageSharedMergeTree.cpp:952` — 同名 `Outdated` 占位挡住重建分片）**：`switchSharedParts` 遇到同名 `Outdated` 分片直接 `continue`。当前第 3 步无 PartsKiller、旧目录仍在盘上所以会换块号；但到第 5/7 步清理快于 `old_parts_lifetime`（480s）时，分区删后重建的新 `1_0_0_0` 会被旧 `Outdated` 同名条目挡住长达 8 分钟。建议后续（或现在）遇到同名 `Outdated` 时先将其移出 `data_parts_indexes`（原有读取者靠 `shared_ptr` 保活）再加新分片。
2. **S2（`VirtualParts.cpp:50`）**：`removeAbsent` 对 `listed_partitions` 用 `std::find` 线性查找，大分区表为 $O(N^2)$，建议换成 `std::unordered_set<std::string_view>`。
3. **官方文件改动与结构评价（无问题）**：`InterpreterSystemQuery.cpp`（+22 行）和 `attachSystemTables.cpp`（+7 行）均严格放在 `#if CLICKHOUSE_CLOUD` 下，改动最少且官方依据扎实（`ASTSystemQuery.h:148-149`、`ActionLocksManager.cpp:23`、`AccessType.h:380`、`04499`、`02438`、`web/04:58-68`、`web/36:40`）；整体代码简洁清晰，无 SRMT 影子。

---

## 三、第五节 5 条待定点意见（官方痕迹检索）

1. **系统表列（`system.virtual_parts`、`system.shared_merge_tree_fetches`）**：检索 `src/`、`tests/` 与 `docs/official-sources/`，仅确认两张表存在与定位（`web/04:58-68`、`web/36:40`），无官方列名清单。**同意当前列设计**（照设计 7.2 起点，增加 `partition_version` 利于诊断，第 4/7 步再填意图和删除范围列）。
2. **`STOP VIRTUAL PARTS UPDATE` 时第二段照常跑**：检索 `tests/queries/0_stateless/04499_system_cluster_access_types.sh`、`web/36`、`web/68`，只证实命令名、权限 `SYSTEM VIRTUAL PARTS UPDATE` 和 `ActionLocks::VirtualPartsUpdate = 11`，无官方语义细节。**同意当前做法**——只停第一段（不再从 Keeper 拉新状态），第二段继续用已知状态本地跟上，且正好支持“停更新后用 `SYNC REPLICA PULL` 只拉虚拟分片、用默认 `SYNC REPLICA` 拉并装载”的测试语义。
3. **outdated 本地保留**：官方测试 `02995_forget_partition.sh:23-24`（`-- Same with old_parts_lifetime for SMT`）证实 SMT 遵循 `old_parts_lifetime`；已核 `MergeTreeData::removePartsFinally`（`MergeTreeData.cpp:4334-4395`）只从内存索引移除、不碰共享盘。**同意**，待第 5 步接 HTTP 确认与 `condemned`。
4. **本机提交保护**：无官方痕迹。思路本身有必要（防旧状态把本机刚提交分片误撤），但当前实现有竞态、新分区误撤和泄漏，须按 **M3** 修正。
5. **ProfileEvents 计数口径**：**查到官方源码说明**（`src/Common/ProfileEvents.cpp:1363-1371`）：
   - `SharedMergeTreeVirtualPartsUpdatesFromZooKeeper`：“Virtual parts updates count from ZooKeeper”（按轮计 1）——**吻合**；
   - `...PartitionsFromCache`：“Number of partitions skipped ... because their stat was up to date”（按分区计）——**吻合**（按 M1 修正 `ZNONODE` 误计即可）；
   - `...Partitions`：“Number of partitions discovered from ZooKeeper ... because their stat was not present or stale”（按分区计）——**吻合**；
   - `...FullyCached`：“Number of virtual parts discoveries where all partitions were used from the discovery cache”（按轮计 1）——**吻合**。

---

## 四、第 2 步第十四节顺带复核

- **第 2 项（`switchSharedParts` PreActive 清理，`StorageSharedMergeTree.cpp:963-976`）**：先 `transaction.clear()` 再核 `data_parts_by_info` 同对象才经索引撤销、否则仅改回 `Temporary`，**已改对，无问题**。
- **第 1 项（注销副本时点与无 Keeper ATTACH 后 `DROP`，`StorageSharedMergeTree.cpp:335-346, 483-499, 804-816`）**：
  - 注销副本顺序（先删叶子 → 置 `has_metadata_in_zookeeper = false` → `tryRemove(replica_path)` → `trySet(replicas)`）与 `StorageReplicatedMergeTree.cpp:1588-1632` 一致，**无问题**。
  - **1 处小建议（不阻塞第 2 步当前放行，建议接入第 8 步 ALTER 前修）**：`drop()`（`:804-816`）在从未连上 Keeper 时调 `initializeSharedDirectory(loadReplicaFromKeeper(zookeeper), false)`：一方面会在即将删除的共享盘上多余地建 `path_on_disk` / `detached` / `format_version.txt`，另一方面 `loadReplicaFromKeeper` 含严格 `checkTableStructure(..., /*strict=*/ true)`，未来表结构漂移后只读表将因 `INCOMPATIBLE_COLUMNS` 无法 `DROP TABLE`。建议改为在 `drop()` 里仅核 `creator_info` 并读 `path_on_disk` 传给 `expected_path_on_disk`，不建目录、不校验列结构。
- **第 2 步结论**：**仍可放行**。
