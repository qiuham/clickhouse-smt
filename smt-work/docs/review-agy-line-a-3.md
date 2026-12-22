# 线 A 设计稿第四稿复审报告（`2026-12-16-line-a-alter-mutations-design.md`）

审查对象：`/home/ham/work-clickhouse-smt/docs/2026-12-16-line-a-alter-mutations-design.md`（第四稿）
对照材料：`/home/ham/work-clickhouse-smt/docs/2026-12-16-no-official-changes-audit.md`、第 2 轮审查 `review-agy-line-a-2.md`、`ClickHouse-v1`（26.8 LTS 源码与第一版 `StorageSharedMergeTree`）。

总评：第三稿对第 2 轮两家审查的回应非常扎实，我的 R2-M1…R2-M4 核心问题全部正确解决；第四稿按“路线一”对齐官方目录树与云挂接点后，线 A 自身确实可做到 **0 行官方文件改动**。复审第四稿新引入机制及细化条款后，发现 **3 处必须改**（1 处 `MetadataStorageFromKeeper` 契约不全导致包装 `MetadataStorageFromDisk` 时内存/WAL 无限泄漏与删块百次空转卡顿、1 处 `MergeMutateIntention.h` 临时目录命名与 26.8 源码及 `FunctionsMergeTreePartInfo` 均冲突、1 处 §6.2 第 4 步把去重合并检查误写在“删、改名”前缀下会导致 `ADD COLUMN` 死锁去重合并）以及 **5 处建议**。修正这 3 处后即可进入编码阶段。

---

## 一、第 2 轮 R2-M1–R2-M4 解决情况核验

| 编号 | 第 2 轮问题 | 第三/四稿处理 | 复审结论 |
|---|---|---|---|
| **R2-M1** | 补丁栅栏要求加载期间 `/updates` 版本不变，持续 `UPDATE` 下活锁 | §10.3 改为单调推进 `patches_synced_version = max(原值, U)`，首次无更新表 `-1 → 0`；§10.2 固定目标等待 | **已正确解决** |
| **R2-M2** | §7.9 按区间判 KILL 永久屏蔽后续坏变更报错 | §3、§7.4、§7.9 改为记录本次实际执行的 `applied_versions`，本机写入后立即更新内存并唤醒等待者 | **已正确解决**（另见 R3-S2 补清理水位边界判断） |
| **R2-M3** | §7.10 允许 KILL `DROP COLUMN` 等导致删后重建同名列读出僵尸数据 | §7.10 扩大为首版拒绝 KILL 全部 ALTER 变更（`isAlterMutation()`），并写明坏数据恢复路径 | **已正确解决**（比第 2 轮建议更保守稳妥） |
| **R2-M4** | §10.4 快照纳入无 pin 过期补丁读到已删 S3 对象 | §10.4 引入 `retained_patches` 持 `DataPartPtr` 强引用与当前会话有效占用，无有效占用不交出 | **已正确解决**（另见 R3-S4 补会话丢失驱逐与 §10.5 残留句子清理） |

---

## 二、必须改（3 项）

### R3-M1. `MetadataStorageFromKeeper` 仅要求 `getBlobsToRemove` 返回空不够：按核对报告 5.7 包装 `MetadataStorageFromDisk` 会导致内存/WAL 无限泄漏、删块百次空转卡顿及 inline 文件破坏清单
- **涉及**：第 8.1 节（第 349–353 行）、第 18 节 H2（第 645 行）；对照核对报告 5.7（第 317–324 行）及 26.8 源码 `MetadataStorageFromDisk.cpp:350-384,489-492`、`MetadataStorageFromDiskTransactionOperations.cpp:432,491,505,583,601`、`DiskObjectStorageTransaction.cpp:57-72,419,680-681,765-781`、`SharedPartManifest.cpp:178-184`。
- **对象误删安全性核验（先给结论）**：
  已逐条核查 26.8 `DiskObjectStorage` 全部 `removeObject*` 调用点：
  1. `BlobKillerThread.cpp:98,146` 仅删除 `metadata_storage->getBlobsToRemove()` 返回的对象；
  2. `DiskObjectStorageTransaction::undo()`（`:765-781`）仅删除本次未提交事务新上传的 `written_blobs`，`createHardLink` 不向 `written_blobs` 登记，因此事务回滚不会误删借用对象；
  3. 其余直接删对象路径都在 `Plain` / `PlainRewritable` 元数据存储里，不涉及 `MetadataStorageType::Keeper`。
  因此，**只要 `MetadataStorageFromKeeper` 自身不删对象且 `getBlobsToRemove()` 为空，借用对象不会被盘层误删**。
- **但第四稿对 `MetadataStorageFromKeeper` 的契约存在 3 处致命缺口**（第一版 `keep_objects_on_remove` 撤回后，若按核对报告 5.7 直接包装原生 `MetadataStorageFromDisk` 并仅覆盖 `getBlobsToRemove()` 返回空）：
  1. **内存与 WAL 无限泄漏**：原生 `MetadataStorageFromDiskTransaction::commit()` 无条件把删除/覆盖/截断收集到的 `objects_to_remove` 塞进内存队列 `MetadataStorageFromDisk::objects_to_remove`（开 `persistent_removal_log` 时还会追加写 `.metadata/blobs_to_remove.log`）。即使上层传 `should_remove_objects = false`，`ReplaceFileOperation`（`:432`）、`RewriteFileOperation`（`:491,505`）、`TruncateMetadataFileOperation`（`:583,601`）也一律收集。`getBlobsToRemove()` 永远返回空会导致 `recordAsRemoved()` 永不被调用，该队列与日志会无限增长直至 OOM/写满盘。
  2. **`wait_for_blob_removal` 开启时每次本地删除空转 100 轮**：`DiskObjectStorageTransaction::commit()`（`:680-681`）会调用 `waitBlobRemoval(metadata_transaction->getSubmittedForRemovalBlobs())`，只要 `metadata_storage->hasPendingRemovalBlobs(blobs)` 返回真就循环 100 次 `blob_killer->triggerAndWait()`（`:62-63`），而 `blob_killer` 每次拿到空列表，队列永远消不掉。
  3. **`supportsInlineData()` 必须为假**：若 `MetadataStorageFromKeeper` 返回 `supportsInlineData() == true`，小文件（如 `count.txt`、`metadata_version.txt`）会内联在元数据里、不落 S3 对象（`DiskObjectStorageTransaction.cpp:419`），`SharedPartManifest::build`（`SharedPartManifest.cpp:182-184`）会因 `object_bytes != file.size` 直接抛 `CORRUPTED_DATA`，其他副本也无法读取。
- **改法**：
  在 §8.1 和 §18 H2 补齐线 A 对 `MetadataStorageFromKeeper` 的完整契约（供全局实现 H2 遵守）：
  1. 事务提交**绝不**把任何对象送入待删队列或 WAL（不要直接转发给 `MetadataStorageFromDiskTransaction`；应自写 `MetadataStorageFromKeeperTransaction` 直接基于 `DiskLocal` + `MetadataOperationsHolder`，提交时丢弃 `objects_to_remove`）；
  2. 显式保证 `getBlobsToRemove()` 返回空、`hasPendingRemovalBlobs()` 返回 `false`、`getSubmittedForRemovalBlobs()` 返回空、`getDeadBlobsQueueEstimate()` 返回 `0`；
  3. 显式保证 `supportsInlineData()` 返回 `false`、`supportsEmptyFilesWithoutBlobs()` 返回 `true`、`commit(NoCommitOptions{})` 可用（供 `SharedPartManifest::materialize`）；
  4. `isTransactional()` 与 `tryCommit(NoCommitOptions{})` 保持一致（`DiskObjectStorage.cpp:456-465` 在 `isTransactional() == true` 时会循环调 `tryCommit(NoCommitOptions{})`，若基于本地元数据建议 `isTransactional()` 返回 `false`）。

### R3-M2. 第 3.1 节 `MergeMutateIntention.h` 的临时目录命名在 26.8 不可行且与 `FunctionsMergeTreePartInfo` 不兼容，且混装了值数据与 RAII 句柄
- **涉及**：第 3.1 节（第 122 行）、第 12 节（第 462 行）；对照 26.8 源码 `MergeTask.cpp:559-561,586`、`MutateTask.cpp:3637,4236,4372`、`FunctionsMergeTreePartInfo.cpp:61-118`。
- **问题**：
  1. **不改官方文件无法改变本地临时目录名**：第 3.1 节称“本服务产出时的临时目录名用 `<前缀>_<结果块名>_try<N>`，和官方函数能解析的格式一致”。但核实 26.8 源码：
     - `MergeTask.cpp:559-561,586` 对顶层合并（`parent_part == nullptr`）硬编码 `tmp_merge_<part>`，`suffix` 参数仅在投影合并（`parent_part != nullptr`）时生效；
     - `MutateTask.cpp:4372` 硬编码 `tmp_mut_<part>`，`:4236` 硬编码 `tmp_clone_`，`:3637` 硬编码 `tmp_empty_`。
     因此无法在不改官方文件的前提下把本地临时目录改成 `_try<N>` 格式。
  2. **与官方解析函数 `FunctionsMergeTreePartInfo.cpp:61-118` 本身也不兼容**：`unpackPartName` 先按 `_try` 剥尾缀，再按 `_` 统计段数 `switch (number_of_segments)`，只接受 `4 / 5 / 6` 段（`prefix_partition_min_max_level[_mutation]`），意味着 `<前缀>` 不能含下划线（如 `merge_`、`mutate_`）。若是 `tmp_merge_all_1_5_1_42_try1`，剥掉 `_try1` 后有 7 段，直接抛 `BAD_ARGUMENTS`。官方该格式是 Keeper 意向名/逻辑任务名，并非本地临时目录名。
  3. **值数据与 RAII 析构副作用混装**：把需要进 `common_entries` 映射频繁拷贝/解析的序列化字段，与“析构时释放本服务 `merges_in_progress` 登记并触发 `smt_merge_mutate_intention_freeze_in_destructor`”的 RAII 句柄混在同一个类里，极易在拷贝、临时对象解析时误触发析构动作。
- **改法**：
  1. 撤回“本地临时目录名用 `<前缀>_<结果块名>_try<N>`”，保持 26.8 原生 `tmp_merge_`/`tmp_mut_`/`tmp_clone_`/`tmp_empty_`；`<merge|mutate>_<结果块名>_try<N>`（单段前缀，不含下划线）仅作为意向逻辑标识或日志名；
  2. 把纯序列化结构与 RAII 登记句柄分离（例如 `MergeMutateIntentionData` / `SharedPartEntry` 存纯数据，`MergeMutateIntention` 作为仅由执行中任务持有的不可拷贝 RAII 句柄，在析构时触发 `smt_merge_mutate_intention_freeze_in_destructor` 并释放 `merges_in_progress`，或反向拆成 `MergeMutateIntention` + `MergeMutateIntentionGuard`）；
  3. 明确 `MergeMutateIntention.h` 与 `SharedMergeTreeMutationEntry.h` 被官方 `Functions/` 和 `Backups/` 直接 `#include`，须保持极简自包含头文件，严禁 `#include <Storages/StorageSharedMergeTree.h>`。

### R3-M3. 第 6.2 节第 4 步把“检查无未产出去重合并”和“记下 `/mutations` 版本”放在“删、改名：”前缀下，会漏拦 `ADD COLUMN` 等 ALTER 导致去重合并永久死锁
- **涉及**：第 6.2 节第 4 步（第 196 行）、第 6.5 节（第 215 行）、第 5 节 T1/T4′（第 156、160 行）。
- **问题**：
  第 6.5 节规定：去重合并条目记精确 `metadata_version`，产出者本地元数据版本必须**严格等于**它，靠“未产出期间 ALTER 报 `CANNOT_ASSIGN_ALTER`”保证全集群停在同一版本。
  但第 6.2 节第 4 步写成：
  > 4. **删、改名**：检查不影响未完成的变更；检查没有未产出的去重合并（第 6.5 节）；记下 `/mutations` 版本。
  按字面实现会把整条第 4 步放进 `if (has_drop_or_rename)`，于是纯元数据 ALTER（如 `ADD COLUMN`、`MODIFY DEFAULT`、`ADD PROJECTION`）既不检查未产出去重合并，也不带 `/mutations` 版本检查：它能把 `/metadata` 从 v0 推进到 v1，全集群服务随后升级到 v1，而那个要求 `== v0` 的未产出去重合并将**永远无人能产出**，永久卡死。
- **改法**：
  第 6.2 节第 4 步拆清作用范围：
  - **所有会改 `/metadata` 的 T1/T2 ALTER** 一律检查“没有未产出的去重合并”并记下 `/mutations` 版本（供 T1/T2 的 `check /mutations`）；
  - 仅“检查不影响未完成的变更”限定在删、改名命令。

---

## 三、建议（5 项）

### R3-S1. 第 6.1 节 `produce_settings` 应精简为执行期真正读取的设置，避免单机或 `ON CLUSTER` 改设置把在途条目永久卡死
- **涉及**：第 6.1 节（第 187–188 行）、Q1。
- **核实**：检索 26.8 `MergeTask.cpp` 与 `MutateTask.cpp`：
  - `min_bytes_for_wide_part`、`min_rows_for_wide_part`、`apply_patches_on_merge` 在 `MergeTask.cpp` 与 `MutateTask.cpp` 中**均不被读取**（块格式已由条目 `part_type`/`storage_type` 固定，待应用补丁已由条目 `patch_parts` 固定）；`index_granularity` 为建表只读设置。
  - 若把这些设置放进 `produce_settings` 且本地值不同就拒绝产出，那么单节点或 `ON CLUSTER` 全集群执行 `ALTER TABLE t MODIFY SETTING min_bytes_for_wide_part = 0`（或 `apply_patches_on_merge = 0`）时，恰巧已分配未产出的合并/变更条目会因**没有任何服务再匹配旧值**而永久卡死。
- **建议**：`produce_settings` 仅记录执行期确实读取且当前表真的生效的设置——即**仅当表存在投影时**，合并记 `deduplicate_merge_projection_mode`（`MergeTask.cpp:1375`），变更记 `lightweight_mutation_projection_mode`（`MutateTask.cpp:2877,4349,4457`）。

### R3-S2. 第 7.9 节错误适用判定补上 `u <= cleaned_up_watermark`，闭环“未写 `error` 前已被清理”及重启副本竞态
- **涉及**：第 7.9 节（第 301 行）、第 7.12 节（第 319 行）。
- **原因**：若某未产出 `Mutate` 条目第 1 次尝试已越过取消界正在执行（此时条目 `error` 为空），期间 `42` 被 KILL 且被第 7.12 节清理（`/mutations/42` 已删、水位 `>= 42`），随后该尝试失败并写入 `applied_versions = [42, 43]`。此时新重启的服务内存中并无 `42` 的 `killed=1` 记录。
- **建议**：利用第 7.12 节不变量（任何**已完成**的变更都不可能在仍有未产出 `Mutate` 覆盖它时被清理），因此只要 `error.applied_versions` 中存在任意版本 `u <= cleaned_up_watermark`（已不在 `/mutations`），`u` 必然是被取消后清理的。第 7.9 节“适用”条件补一条：`applied_versions` 中既没有已取消的版本，也没有 `<= cleaned_up_watermark` 的版本。

### R3-S3. 第 14 节云块表与第 18 节 H4 勘误：`setPreferredFileOrder`/`getPreferredFileOrder` 开源 26.8 已有声明
- **涉及**：第 14 节（第 515 行）、第 18 节 H4（第 647 行）、第 20 节（第 711 行）。
- **核实**：`IDataPartStorage.h:330` 已声明 `virtual void setPreferredFileOrder(const Strings &)`，`IMergeTreeDataPart.h:569` 已声明 `virtual Strings getPreferredFileOrder() const`，且 `MergeTask.cpp:2397`、`MergeTreeDataWriter.cpp:447` 已无条件调用。核对报告 4.3 并未漏掉它们，乙类缺口只有 `IMergeTreeDataPart::is_prewarmed`。建议更正表述，免得全局第 0 步误改这两个官方头文件。

### R3-S4. 第 10.4–10.5 节 `retained_patches` 两处细节收口
1. **清理 §10.5 残留句子**（第 430 行）：既然补丁删除标记现已立即登记已处理、受保护补丁进 `retained_patches`（第 432 行），“新普通块加载后立即重跑一次标记处理（A2-S5.5）”已无实际效果；应改为“本地过期普通块被 `clearOldLocalParts` 删除后检查释放 `retained_patches`（有释放时置 `more_work = true` 加速清理其本地元数据与占用）”。
2. **会话丢失后驱逐已 `condemned` 的保留补丁**（第 10.4 节）：`pinWorkingSetParts`（`SharedMergeTreeSync.cpp:1367`）目前只扫描 `Active` 块，当会话丢失重连发现某 `part_id` 已被 `condemned` 时，须同步从 `retained_patches` 中移除对应项，避免失去占用的失效补丁长期占着 `DataPartPtr` 引用计数无法释放本地元数据。

### R3-S5. 第 11 节临时目录替换与第 13 节 `CLICKHOUSE_CLOUD=1` 下的测试覆盖
1. **§11 `materialize` 临时目录替换**：`DiskLocal::moveDirectory` 不能直接覆盖已存在的非空目标目录，且临时目录须受 `claimTemporaryPartDirectory` 保护以防被 `clearOldTemporaryDirectories` 并发误删；建议写明“新建受保护临时目录 → 建完后若旧目录存在则先移走/删除旧目录元数据 → 移入目标路径”。
2. **§13 `CLICKHOUSE_CLOUD=1` 下 `Wide` 块与本地盘测试**：打开 `CLICKHOUSE_CLOUD=1` 后 `default_min_bytes_for_wide_part` 变为 1 GiB（`MergeTreeSettings.cpp:39`），小表默认全落成 `Compact` 块（不触发按列硬链接借用）。对象借用与多列变更测试须显式加 `SETTINGS min_bytes_for_wide_part = 0` 覆盖 `Wide` 块；无 S3 环境的本地测试可通过 `type = local_blob_storage` + `metadata_type = keeper`（`RegisterDiskObjectStorage.cpp:69-84` 支持）走同一 `MetadataStorageFromKeeper` 路径。

---

## 四、无问题

1. **第 3 稿采纳的第 2 轮全部核心机制**：§7.2 一致读取与重读未终态旧条目、§7.5 取消界、§7.7–7.8 终态/指针/可清理三分与重连按水位恢复、§7.12 连续前缀清理（区分完成与取消）、§7.15 `IN PARTITION` 固定 ID + 预解析缓存 + 逐命令按原分区过滤、§8.2 整文件借用与主人数 ≥ 64 先单块重写、§10.2 `SharedMergeTreeSinkPatch` 注入原表元数据版本、§10.3 统一合并补丁规则、§10.5 补丁回收使用发现补丁后的原分区重列视图，逻辑均严密闭环。
2. **`SharedMergeTreeMutationEntry.h`（§3.1）**：放在 `src/Storages/SharedMergeTree/SharedMergeTreeMutationEntry.h`、接口对齐 `ReplicatedMergeTreeMutationEntry` 并扩展 `op_id`/`killed`/ALTER 前元数据/瞬态分区 ID 缓存，既满足 `BackupCoordinationReplicatedTables.cpp:5` 的 `#include`，又自然承载线 A 协调需求，设计合理。
3. **线 A 零官方文件改动**：核实第 14 节云块表与虚函数挂接点，线 A 自身确实无需改动任何官方文件；全部故障点复用官方已声明的 `smt_*` 合理。

---

## 五、剩余未决问题倾向（第 16 节）

- **Q1（设置）**：**赞成**推荐方案（只改本服务、不拒绝本地修改），但建议按 **R3-S1** 把 `produce_settings` 精简为执行期真正读取的投影模式设置，消除改常用设置把在途条目卡死的风险。
- **Q10（不能 KILL 的变更）**：**接受设计稿推荐（首版拒绝 KILL 全部 ALTER 变更）**。第 2 轮 O2-3 指出 `MODIFY COLUMN` 改类型带来的 `READ_COLUMN` 同样影响索引与补丁读时转换，首版统一拒绝 `isAlterMutation()` 更稳妥，且 §7.10 第 4 条已明确坏数据时的 `DROP PARTITION` / 备份恢复兜底。
- **Q11（官方文件依赖 H0/H1/H4/H5）**：**赞成**归口第 0 步和核对报告；注意按 **R3-M1** 补齐 H2（`MetadataStorageFromKeeper`）契约，按 **R3-S3** 去掉 H4 中对 `setPreferredFileOrder`/`getPreferredFileOrder` 的误记。
- **Q2–Q9**：均已达成一致，无异议。
