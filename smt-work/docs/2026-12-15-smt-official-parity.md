# SharedMergeTree 对标官方清单（2026-12-15）

目的：用官方 SharedMergeTree 当标准，逐项列出它有什么、我们第一版做不做、怎么做。缺什么一眼能看到。

官方代码闭源。能看到的全部公开线索（都在 v26.8.65.19-lts 源码和随附文档里）：

| 来源 | 数量 | 位置 |
|---|---|---|
| 表设置项 `shared_merge_tree_*` | 55 | `src/Storages/MergeTree/MergeTreeSettings.cpp` |
| 查询级、服务器级设置 | 约 25 | `src/Core/Settings.cpp`、`ServerSettings.cpp`；文档 `parts-killer`、`parts-kill-delay-period` 等 |
| 故障点 `smt_*` | 44 | `src/Common/FailPoint.cpp`（无条件声明，我们能直接用） |
| 运行指标 `SharedMergeTree*` | 约 90 | `src/Common/ProfileEvents.cpp`、`CurrentMetrics.cpp`（无条件声明，我们能直接计数） |
| Cloud 文档 | 1 篇主文档 + 设置说明 + 读一致性 | `docs/products/cloud/features/infrastructure/shared-merge-tree.mdx` 等 |

原始清单（逐条带说明）：`official-smt-raw.md`。下面按机制归类。“推断”指从名字和说明推出的官方做法，没有代码可核。

外审编号：`O-n` 指 openai 外审第 n 条（`review-openai-v1.md`）。

---

## 总表

| 编号 | 机制 | 官方 | 第一版 | 对应外审 |
|---|---|---|---|---|
| M1 | 副本集合 | 有 | 做（简化） | O-13 |
| M2 | 写入提交 | 有 | 做 | O-12、O-18、O-20 |
| M3 | 写入去重 | 有 | 做 | O-7、O-21 |
| M4 | 数据块集合同步（虚拟数据块） | 有 | 做（每台直读 Keeper） | O-10、O-11、O-23 |
| M5 | 数据块元数据加载 | 有 | 做（只从 S3） | O-30 |
| M6 | Keeper 里的数据块记录格式 | 有 | 做（先不内联） | O-24、O-25 |
| M7 | 合并选择和分配 | 有 | 做 | O-22、O-27 |
| M8 | 合并协调者 | 有 | 不做（以后） | O-31 |
| M9 | 合并提交 | 有 | 做 | O-3、O-4、O-18 |
| M10 | 接管（takeover） | 有 | 待查清再定 | O-3 |
| M11 | 旧数据块生命周期：过期 → 确认 → 待删 → 删除线程 | 有 | 做 | O-1、O-2、O-12、O-26 |
| M12 | 共享文件引用计数 | 有 | 不做（没有数据变更就用不到） | — |
| M13 | 一致读 | 有 | 做 | O-15、O-16 |
| M14 | 分区操作 | 有 | 做 DROP/TRUNCATE | O-5、O-6、O-7、O-8、O-9 |
| M15 | 数据变更、轻量更新、快照 | 有 | 不做（明确报错） | O-17 |
| M16 | 损坏数据块 | 有 | 做（只报错、不自动修） | — |
| M17 | 备份恢复 | 有 | 不做（明确报错） | O-17 |
| M18 | 内省：系统表、指标 | 有 | 指标做；`system.virtual_parts` 等以后 | O-32 |
| M19 | 表的生命周期（Shared 数据库、共享目录） | 有 | 做删表保护 | O-13、O-14 |
| M20 | 缓存预热、冷数据块 | 有 | 不做（以后） | — |
| M21 | 节点间 HTTP | 有 | 不做 | — |

---

## M1 副本集合

**官方证据**：`replica_set_max_lifetime_seconds`=1800、`inactive_replica_cutoff_seconds`=0、`update_replica_flags_delay_ms`=30000、`create_per_replica_metadata_nodes`=false；
指标 `ReplicaSetUpdate*`、`Min/MaxActiveReplicas`、`Min/MaxInactiveReplicas`；故障点 `smt_detach_part_replica_set_change_before_commit`。

**官方做法（推断）**：Keeper 里登记所有副本（活跃、不活跃）；每台服务缓存一份副本集合，定期刷新；不活跃超过一定时间的副本不再计入。

**第一版**：`/replicas/<服务>` 持久登记（建表时建，删表时删，重启和 DETACH 不删）+ `/replicas/<服务>/alive` 临时在线标记。
区分“拥有这张表的服务”和“在线的服务”，删表时按前者判断（O-13）。

## M2 写入提交

**官方证据**：故障点 `smt_commit_write_zk_fail_before_op`、`_after_op`、`smt_insert_fake_hardware_error`、`smt_sleep_after_hardware_in_insert`、
`smt_throw_keeper_exception_after_successful_insert`、`smt_insert_retry_timeout`、`smt_commit_exception_before_op`、`smt_add_part_sleep_after_add_before_commit`、
`smt_commit_tweaks_gate_open/close`。

**官方做法（推断）**：写入提交是一次 Keeper 操作；官方专门测了“Keeper 成功后客户端收到异常”“硬件错误（连接断）”“加入内存后、提交前暂停”这几种情况，
说明官方也区分“确定失败”和“结果不确定”。

**第一版**：照 ReplicatedMergeTree 的提交状态机。提交结果分 5 种（O-18）：确认成功 / 确认未提交 / 业务冲突 / 结果不确定 / Keeper 成功但本地应用失败。
只有“确认未提交”才允许删本次的对象。结果不确定时按提交操作身份（见 M6）查 Keeper。
测试直接用官方这 10 个故障点名。

## M3 写入去重

**官方证据**：`memo_ids_remove_timeout_seconds`=1800；故障点 `smt_dedup_conflict_part_name_missing`；指标 `FetchDeduplicated`。

**官方做法（推断）**：去重编号（官方叫 memo id）按时间保留 1800 秒；专门测了“冲突的去重编号找不到对应数据块”（数据块已被删除）。

**第一版**：复用官方 26.8 的去重代码（`DeduplicationInfo`、`/deduplication_hashes`）。保留窗口按时间（照官方 1800 秒）为主，不按条数，避免写入快时窗口缩到几百秒（O-21）。
DROP/TRUNCATE 时同时删对应范围的去重编号（O-7）。冲突编号对应的数据块已经不在了，按“不是重复”处理（官方故障点说明官方测了这种情况）。

## M4 数据块集合同步（虚拟数据块）

**官方证据**：`parts_load_batch_size`=32、`initial_parts_update_backoff_ms`=50、`max_parts_update_backoff_ms`=5000、`idle_parts_update_seconds`=3600、
`virtual_parts_discovery_batch`=1、`max_parts_update_leaders_in_total`=6、`..._per_az`=2、`leader_update_period_seconds`=30、`read_virtual_parts_from_leader`=true、
`use_too_many_parts_count_from_virtual_parts`=0；指标 `VirtualPartsUpdates*`（15 个，含“从 Keeper”“从负责人”“按分区缓存”）、`AssignedCurrentParts`；
故障点 `smt_simulate_part_removed_during_load`、`smt_part_update_duplicated_part`；Cloud 文档：`system.virtual_parts` 存“当前数据块 + 进行中的合并、变更、删分区”。

**官方做法（推断）**：
- “虚拟数据块”= Keeper 里的当前数据块 + 已分配但没完成的操作的结果。合并选择用它（指标 `VirtualPartsUpdatesForMergesOrStatus`）。
- 更新有退避（50 毫秒起，最多 5 秒），空闲时 3600 秒兜底一次。
- 按分区缓存（`...PartitionsFromCache`、`...FullyCached`），不是每次全量列。
- 规模大时只有少数“负责人”读 Keeper，其它服务向负责人要。
- 专门测了“加载时数据块被删”和“同一个数据块重复更新”（O-10）。

**第一版**：
- 每台服务直读 Keeper（服务少，不要负责人）。
- 同一张表同一时间只跑一轮同步，变化合并成一个“需要再跑”标记；退避照官方 50 毫秒到 5 秒（O-23）。
- 一轮同步的结果在本地一次性发布：新增、替换、删除在同一个本地锁里完成，不出现 Keeper 里从没有过的集合（O-11）。
- 本服务自己正在提交的数据块（PreActive）不由同步处理（O-10）。
- 按分区缓存留到第二版（规模测试证明需要时再做）。

## M5 数据块元数据加载

**官方证据**：`try_fetch_part_in_memory_data_from_replicas`(_on_startup)=false、`use_metadata_hints_cache`=true、`interserver_http_*`；
指标 `DataPartsFetch*`、`HandleFetchPartsMicroseconds`、`SelectPartsFor{Rendezvous,Coordinated,Full}Fetch*`、`LoadChecksumAndIndexesMicroseconds`、
`TryUpdateDiskMetadataCacheForPartMicroseconds`、`MetadataCacheHintLoadedFromCache`；Cloud 文档：`system.shared_merge_tree_fetches` = “正在把主键和校验和拉进内存”。

**官方做法（推断）**：官方的“下载”（fetch）只拉主键和校验和到内存，不拉数据；来源是 S3 或别的服务（节点间 HTTP）；有三种选择策略（汇合、协调、全量）。

**第一版**：只从 S3 加载；用官方加载线程池并行，每批 `parts_load_batch_size`（32）个。指标 `LoadChecksumAndIndexesMicroseconds` 照名计数。
节点间互传留到以后。

## M6 Keeper 里的数据块记录格式

**官方证据**：`enable_keeper_parts_extra_data`=true、`use_blobs_list_for_parts`=false、`blobs_list_inline_file_max_bytes`=0、`use_outdated_parts_compact_format`=true；
指标 `BlobsListPartsWritten`、`BlobsListBlobsWritten`、`BlobsListInlineFilesWritten`。

**官方做法（推断）**：一个数据块的文件清单（blobs list）可以合成一个 Keeper 节点，小文件可内联；过期数据块用紧凑格式存。默认都没开（设置项默认 false/0），说明官方默认的存法另有一套。

**第一版**（照 O-24、O-25）：
- 清单只存一次，按不会重复的数据块身份 `part_id` 存：`/manifests/<part_id>`。
- `/parts/<数据块名>` 只存 `part_id` 和提交操作身份；`/removed/<part_id>` 只存移入时间。合并和删分区只移动小记录。
- 清单带：表身份、数据块身份、操作身份、版本、校验和、对象存储身份（桶和前缀）、每个文件的大小和对象。
- 小文件内联先不做，等加载实测（O-30）。

## M7 合并选择和分配

**官方证据**：`disable_merges_and_mutations_assignment`、`max_replicas_to_merge_parts_for_each_parts_range`=5、`range_for_merge_window_size`=10、
`postpone_next_merge_for_locally_merged_parts_rows_threshold`=1000000、`..._ms`=0；
指标 `MergeMutationAssignment{Attempt,FailedWithNothingToDo,FailedWithConflict,Successful}`、`MergeSelectingTaskMicroseconds`、`ScheduleDataProcessingJob*`；
故障点 `smt_merge_selecting_task_*`（3 个）、`smt_merge_mutate_intention_freeze_in_destructor`、`smt_dont_merge_first_part`、`smt_merge_task_sleep_in_prepare`、`smt_sleep_in_schedule_data_processing_job`。

**官方做法（推断）**：各服务自己选、在 Keeper 里分配（冲突即失败，计数 `FailedWithConflict`）；同一段数据块最多 5 个服务参与选；按块编号窗口（10）分组，减少冲突；
“意图”（`MergeMutateIntention`）在析构时释放。

**第一版**：
- 合并判定用官方 `DistributedMergePredicate`；候选来自同一次固定快照（O-22）。
- 领取 = 合并意图（`MergeMutateIntention`），带唯一操作身份，绑定领取时的 Keeper 会话（O-3）。
- 冲突后本轮排除这些来源，随机短退避，每轮最多尝试几次（O-27）。窗口分组照官方 `range_for_merge_window_size`：按块编号窗口和服务编号错开选择（细节在方案里定）。
- 指标照官方 4 个 `MergeMutationAssignment*` 计数。

## M8 合并协调者

**官方证据**：`enable_coordinated_merges`=true、`activate_coordinated_merges_tasks`=false 和 10 个 `merge_coordinator_*`、`merge_worker_*`（Sainte-Laguë 分配、选举、每次请求 20 个）。

**第一版**：不做。注意官方 `activate_coordinated_merges_tasks` 默认 false，说明官方默认也是各自选（推断）。服务多、冲突率高时再做（O-31）。

## M9 合并提交

**官方证据**：故障点 `smt_commit_merge_mutate_zk_fail_before_op`、`_after_op`、`smt_commit_merge_change_version_before_op`。

**官方做法（推断）**：合并提交是一次 Keeper 操作；专门测了“提交前有人改了版本”。

**第一版**：提交多操作检查：表身份、领取仍属于本次操作（领取节点的创建事务号 `czxid`）、各来源的记录版本。
结果不确定时按操作身份核对，不按数据块名（O-4）。写入和合并共用一套提交结果判断（O-18）。

## M10 接管

**官方证据**：故障点 `smt_force_takeover_predicate_true`、`smt_takeover_fake_hardware_error_after_set`。

**官方做法（推断，把握不大）**：一个服务接手另一个服务卡住或死掉的工作（可能是合并分配，也可能是删除工作）。

**第一版**：我们的领取是临时节点，服务死了自动释放，别人能重新领取，功能上覆盖了“接管合并”。名字的确切含义没查清，不照抄。

## M11 旧数据块生命周期

**官方证据**：
- 表设置：`enable_outdated_parts_check`=true、`max_replicas_for_parts_deletion`=10、`max_outdated_parts_to_process_at_once`=1000、`outdated_parts_group_size`=2、`use_outdated_parts_compact_format`=true。
- 服务器设置：`parts_kill_delay_period`、`parts_kill_delay_period_random_add`、`parts_killer_pool_size`、`parts_killer_max_condemned_parts_per_batch`（“每轮从 Keeper 取一批待删数据块，保证积压很大时清理也能前进”）。
- 指标：`MergePartsMovedToOudated`、`MergePartsMovedToCondemned`、`OutdatedPartsConfirmation{Request,Invocations}`、`OutdatedPartsHTTP{Request,Response}`、
  `CondemnedParts{KillRequest,LockConflict,Removed}`、`PartsKiller*`、`OutdatedPartsInKeeper`、`CondemnedPartsInKeeper`、`BrokenCondemnedPartsInKeeper`、`HandleOutdatedParts`、`HandleBlockingParts`。
- 故障点：`smt_outdated_parts_exception_response`。

**官方做法（推断）**：
1. 被合并替换的数据块进“过期”（outdated），记在 Keeper。
2. 确认：问各活跃服务（节点间 HTTP）是否还在用；最多 10 个服务参与；分组处理。
3. 都确认不用了 → 进“待删”（condemned），记在 Keeper。
4. 删除线程（parts killer，服务器级线程池）定期从 Keeper 分批取待删数据块，抢锁（`LockConflict`），删对象，删记录。有“坏的待删数据块”计数。

**第一版**（这是外审 O-1、O-2 的答案，照官方分阶段）：
1. 过期：合并或删分区提交时，`/parts` → `/outdated/<part_id>`（只存时间）。
2. 确认：不用节点间 HTTP，用占用（`/pins`）当“还在用”的证明；占用清空、且过了 `old_parts_lifetime` → 一次多操作移到 `/condemned/<part_id>`，
   同时删掉 `/pins/<part_id>` 父节点（原子地禁止之后再占用，O-2）。
3. 删除线程：任何服务都能做；每轮分批取 `/condemned`（照官方批量上限），抢 `/condemned/<id>/lock` 临时节点，删对象，删记录。进程死了别人接着做。
4. 会话过期（O-1）：服务丢了 Keeper 会话，这张表立即进入“只读并暂停查询”状态：新查询报错，正在读共享对象的查询取消；
   重连后重新占用、重新同步，再恢复。代价是网络抖动时查询会失败，换来“没人读才删”这条保证成立。
   为了让“正在读”的查询有时间退出，确认阶段要求占用清空后再等 `parts_kill_delay_period`（照官方服务器设置名）。
5. 指标照官方名计数。

## M12 共享文件引用计数

**官方证据**：指标 `BlobRefCounterSharedBlobs`、`BlobRefCounterNodes`。

**官方做法（推断）**：数据变更后新旧数据块共用没改的文件，Keeper 里记引用计数。

**第一版**：不做。第一版没有数据变更，每个对象只属于一个数据块；清单里写明“对象唯一所有者”。

## M13 一致读

**官方证据**：查询设置 `select_sequential_consistency`（说明：SharedMergeTree 不需要法定多数写入，会给 Keeper 加负担）、
`shared_merge_tree_sequential_consistency_{initial_parts_update_backoff_ms=50, max_parts_update_backoff_ms=1000, parts_update_max_retries=10}`；
故障点 `smt_select_sequential_consistency_before_keeper_fence`、`_after_keeper_get`；Cloud 文档：`SYSTEM SYNC REPLICA LIGHTWEIGHT`。

**官方做法（推断）**：查询前在 Keeper 上做一次“栅栏”（保证读到最新），读 `/parts`，本地没跟上就退避重试（50 毫秒到 1 秒，最多 10 次）。

**第一版**：做。`SYSTEM SYNC REPLICA ... LIGHTWEIGHT` 和 `select_sequential_consistency` 共用一个“等本地追上 Keeper 某个版本”的函数。
要改官方 `InterpreterSystemQuery.cpp`，让 `SYSTEM SYNC REPLICA` 分发到共享表（O-16）。
并行副本查询：第一版只允许官方任务协调方式的并行副本，其它方式（自定义键、分布式索引分析等）先拒绝（O-15）。

## M14 分区操作

**官方证据**：指标 `PartitionOperationRetries`；查询设置 `shared_merge_tree_sync_parts_on_partition_operations`=true；故障点 `smt_clone_partition_pause_before_commit`；
`enable_automatic_empty_partitions_cleanup`=true、`empty_partition_lifetime`=86400。

**官方做法（推断）**：分区操作直接改 Keeper，冲突重试；做完自动同步本服务的数据块集合；空分区过一天自动清理。

**第一版**：
- DROP PARTITION：照 ReplicatedMergeTree 的做法：先取消范围内还没提交的写入（删它们的块编号锁，`clearLockedBlockNumbersInPartition`），再删数据块和去重编号（O-5、O-7）。
- TRUNCATE：照官方，对每个分区做一遍；第一版不提供全表原子性，文档写明（O-6 建议的“表代数”留到第二版评估）。
- 空分区：只清理“分区里没有数据块”的状态，**不删 `/block_numbers/<分区>` 父节点**，块编号永不重复（O-8）。
- 做完立即同步本服务（照官方设置默认 true）。
- DROP PART 后左右重新合并导致的“层级相交”（O-9）：合并判定照官方 `MergeTreeMergePredicate` 再加一条“空隙里不能有本地仍存在的更高层级数据块”，同步在同一锁里先删后加。

## M15 数据变更、轻量更新、快照

**官方证据**：故障点 `smt_mutate_*`、`smt_wait_next_mutation`、`smt_lightweight_*`；设置 `partitions_hint_ratio_to_reload_merge_pred_for_mutations`、`mutations_sync`；指标 `SnapshotParts*`；服务器设置 `snapshot_cleaner_*`。

**第一版**：不做。在引擎入口明确拒绝：`ALTER UPDATE/DELETE`、轻量删除和更新、`supportsLightweightDelete` 返回 false（O-17）。

## M16 损坏数据块

**官方证据**：`max_suspicious_broken_parts`=0、`max_suspicious_broken_parts_bytes`=0；故障点 `smt_check_part_pause_*`。

**第一版**：加载失败的数据块不加入、不解除别人的占用，记日志和指标，下一轮重试；超过官方阈值（0 个）就让表进入只读并报警。不做自动修复。

## M17 备份恢复

**官方证据**：故障点 `smt_restore`、`smt_restore_attach_retry`、`smt_backup_keeper_session_expired_always`；设置 `restore_replicated_merge_tree_to_shared_merge_tree`。

**第一版**：不做，`BACKUP/RESTORE` 明确报错（O-17）。

## M18 内省

**官方证据**：Cloud 文档：`system.virtual_parts`、`system.shared_merge_tree_fetches`；`system.replicas` 包含共享表（`StatusRequestsPools<..., StorageSharedMergeTree>`）；
故障点 `smt_get_status_pause_before_keeper_read`；指标 `OptimizeAsync`、`OptimizeSync` 等。

**第一版**：
- 指标：用到的官方 `SharedMergeTree*` 指标全部照名计数（不用改官方文件）。
- 日志和 `system.part_log` 照官方。
- `system.virtual_parts`、`system.shared_merge_tree_fetches`、`system.replicas` 里显示共享表：第二版（O-32 要的同步进度、积压等先用指标和日志给出）。

## M19 表的生命周期

**官方证据**：Cloud 有 Shared 数据库引擎和共享目录（Shared Catalog，文档 `shared-catalog.mdx`、`database-engines/shared.mdx`）：表结构和生命周期由共享目录管理。

**第一版**（O-13、O-14）：
- 表身份 `table_id` 写在 `/metadata`，所有提交检查它。
- 删表：最后一个**登记**的服务删表时，原子地把表改成“正在删除”，然后由任何服务接着删对象，删完再删 Keeper 目录。
- 本地元数据目录的普通递归删除不能删共享对象：Catalog 兜底删除会直接递归删目录（`DatabaseCatalog.cpp:1721-1756`），
  所以共享表用的盘要设成“普通删除只删元数据”，对象只由删除线程删（要改官方一处，方案里写清）。

## M20 缓存预热、冷数据块

**官方证据**：查询设置 `ignore_cold_parts_seconds`、`prefer_warmed_unmerged_parts_seconds`、MergeTree 设置 `cache_populated_by_fetch`。

**第一版**：不做。查询性能测试时再看是否需要。

## M21 节点间 HTTP

**官方证据**：`interserver_http_connection_timeout_ms`、`interserver_http_timeout_ms`；指标 `OutdatedPartsHTTP*`、`DataPartsFetchFromPeer*`。

**第一版**：不做。确认用 Keeper 占用代替；元数据只从 S3 加载。

---

## 结论：第一版和官方的差距

**照官方做的**：写入提交、去重、同步（退避、批量）、元数据加载（只从 S3）、合并分配（意图）、合并提交、旧数据块分阶段删除（过期 → 确认 → 待删 → 删除线程）、一致读、分区操作、指标名、故障点名。

**有意不做的**（服务少、日志表用不到）：同步负责人、合并协调者、节点间 HTTP、共享文件引用计数、数据变更、备份恢复、缓存预热、专用系统表。

**和官方做法不同的**：
1. 旧数据块“确认没人用”：官方用节点间 HTTP 问；我们用 Keeper 占用 + 会话过期即暂停查询。
2. Keeper 里的数据块记录：官方细节不可见；我们按外审建议用 `part_id` 和清单分开存。
3. 表的生命周期：官方有共享目录；我们第一版在表的 Keeper 目录里自己记登记和“正在删除”状态。
