# 第 13 步代码审查（第一轮，2026-12-19）

## 结论

**必须改。**

本轮检查了 `smt-official` 基于 `ddbaab538` 的未提交改动，以及报告第六至八节。A+B、C+D、E+F 的主体方向大体接续了计划，但发现一项会直接导致已发布对象被删除的数据一致性问题：A 的 `dropCopiedObjects()` 在 abort CAS 成功后删除 S3 对象时，使用的是事务内存中的 `copied_objects`，而不是成功登记记录中的完整对象列表；更严重的是当 abort CAS 未成功时，代码会清空内存对象并放弃处理，需核对其与 pending 记录/回收器的交接合同。另有 E/F 的边界和测试缺口需要在本步补齐或明确登记。

## 一、A 孤儿复制对象回收

### A1. pending 记录格式和登记时序

这部分方向正确：记录位于 `_blob_manager/pending_copies/<ServerUUID>/<disk>/<id>`，包含版本、类型、状态和对象键/大小；`copyObjects()` 在 S3 `copyObject` 前登记，登记失败不继续复制；提交 multi 带记录实例的 `CheckStat + Remove`；回收入 `_blob_manager/dead`，不直接删 S3。

记录状态 `prepared/aborted` 也符合第 4 轮确定的协议。`cleanupPendingCopies()` 与 `cleanupOldTransactions()` 分开，程序入口只入 dead，不直接删 S3，官方边界没有被扩大成第二套 S3 删除器。

### A2. abort/commit/reclaim 三方互斥

提交和回收路径的实例 `CheckStat` 互斥关系基本成立：

- commit 仍要求记录是同一 prepared 实例；
- reclaim 用同一实例 `CheckStat + Remove(record) + Create(dead)`；
- abort 用同一实例 `CheckStat + Set(aborted)`；
- abort 或 reclaim 先赢时，迟到 commit 的 multi 应失败，不能发布分片；
- 结果未知不能被当作未提交。

但实现中必须补严两点：

1. commit 的 `CheckStat` 只检查 version/czxid，pending 记录的 `prepared` 状态主要依赖调用方保存的版本和状态。必须确保任何 `Set(aborted)` 后版本必然变化，且没有可复用同版本的路径；否则不能把“带 CheckStat”描述成状态检查。
2. `reclaimTerminalPendingCopyRecords()` 对超龄 `prepared` 记录可以入 dead。这个判定只能作为“允许尝试 CAS”的调度条件，不能被解释成提交未发生的证明。当前 CAS 失败会安全退出，这一点正确；结果未知也必须保留记录并重试。

### A3. 必须修：abort 后删除对象使用的对象集合不完整

`dropCopiedObjects()` 在 `copyObjects()` 中把每次已生成的对象加入事务内存的 `copied_objects`，但 `writePendingCopyRecord()` 会把本次 `record_objects` 写入 Keeper 记录。进入 `dropCopiedObjects()` 后，代码只调用：

```cpp
copied_objects_storage->removeObjectsIfExist(copied_objects);
```

随后清空 `copied_objects`。如果进程在部分 copy 完成后、或重放/重试路径中内存集合与 Keeper 记录不完全相同，abort 已经成功把记录置为 `aborted`，但删除只覆盖内存集合，记录里剩余对象会留在 Keeper 记录中。更关键的是，后续 `tryRemove(copy_record_path)` 可能成功删除这个 aborted 记录，于是剩余对象失去追踪，既不进入 dead，也不会被 BlobKiller 删除。

**要求：** abort CAS 成功后，必须重新读取并解析该 pending 记录，以记录中的完整 `(key,size)` 集合作为删除集合；或证明 `copied_objects` 与记录内容始终逐项相同且在所有异常/重放路径都成立。删除集合不得依赖易失的事务内存。若删除 S3 部分失败，必须保留 aborted 记录；只有确认记录中的全部对象均删除成功，才可移除记录。这个问题是上线前必须修的逻辑漏洞。

### A4. abort CAS 未成功的交接

当前代码在 `owned_abort == false` 时清空内存对象、清除 in-flight 标志并直接返回。这对“记录已经由 commit/reclaimer 赢得”的情况是安全的，因为不能再删除对象；但对 `tryGet` 失败、Keeper 暂时不可达、记录解析失败等情况，不能把它们都等同于“别人已赢”。必须确保：

- 记录不可达/读取失败时不删除对象，也不丢失后续发现路径；
- 记录存在但状态为 `aborted` 时可由回收器继续收尾；
- 已知 commit/reclaim 已赢时才可以放弃本地删除责任；
- 结果未知的事务不能被普通析构路径报告为安全未提交。

建议在代码中区分 `won_abort`、`already_terminal`、`unknown` 三种结果；至少测试应覆盖 Keeper 读取失败和 abort multi 回包未知。

### A5. 第 4 轮实现细节核对

第 4 轮列出的六项合同总体保持：

- 使用同一记录实例，而非仅按路径；
- abort 先 CAS 再删对象；
- commit/reclaim 失败不得继续发布；
- 年龄和 in-flight 只作调度；
- 删除失败保留记录；
- 不直接走 S3 删除器。

但 A3 的“abort 使用记录完整对象集合”尚未落实，故 A 不能放行。

## 二、B 冻结保护

B 的官方文件改动范围符合已批准清单：仅 `DataPartStorageOnDiskFull.{h,cpp}` 的 `#if CLICKHOUSE_CLOUD` 增加 `freeze` override；只在 Keeper metadata storage、没有已有 `external_transaction` 时套事务；基类 `freeze` 传空 callback；事务 commit 成功后再执行原 callback；事务失败只 undo 当前事务，不调用共享 shadow 的递归删除。

这一实现接续了官方 `IDataPartStorage::freeze` 虚函数、`DataPartStorageOnDiskBase::freeze` 和 `ClonePartParams.external_transaction`，没有改公共 `Backup.cpp` 或通用 `removeSharedRecursive`。B 方向可接受。

仍需把 callback 失败语义写进测试/报告：盘事务已成功但 callback 失败不能伪装成整个 FREEZE 可安全回滚。

## 三、C/D 云引擎与变体

### C

`cloud_mode` 门控、`cloud_mode_engine` 0–4、Alias 清理、Distributed 参数提取、显式 disk/storage_policy 经 context 判断真实远端盘、三处 Shared 认领以及一次转换的整体方向符合计划。官方 `InterpreterCreateQuery.cpp` 改动仍在认可的 Cloud 挂接清单内。

需注意：未知 inline disk 类型按本地处理是自定的保守策略，不能写成官方语义；应有拒绝/测试，而不是静默把错误配置转换成 Shared。三处 Shared 认领只能做等价族识别，不能顺带修改普通 Replicated 逻辑。

### D

8 个变体的测试覆盖方向正确，但报告只给出测试脚本结果，未说明每个变体是否真实覆盖参数比较、合并/OPTIMIZE FINAL、重启接管、双副本一致和 cloud_mode 转换。若脚本确实覆盖则补明矩阵；若没有，不能用“8 变体脚本 PASS”代替逐项覆盖声明。

## 四、E 并行副本与缺块即时加载

E 的官方改动位置正确：

- `select_sequential_consistency` 早返回；
- custom key 多分片 warning；
- `setCurrentComponent` guard；
- `MergeTreeData` Cloud 虚钩子；
- `ReadFromMergeTree.cpp` 的 FINAL/非 FINAL 缺块调用；
- `StorageSharedMergeTreePartsUpdater::loadPartForDistributedRead` 复用 FetchGuard；
- 不改 `ReadFromMergeTreeAtWorker`。

这比直接实现无状态 worker 更贴近官方路径，官方文件修改也在批准清单内。

必须核实两个边界：

1. 缺块加载调用必须只发生在完整 SMT 副本路径，不能让默认 `MergeTreeData` hook 影响普通 MergeTree；
2. 记录过期、分区换代、Keeper 记录消失、加载失败必须统一抛 `NO_SUCH_DATA_PART`，不能返回部分数据。并发加载必须确实共用 FetchGuard，而不是只有注释声称共用。

`SYSTEM STOP FETCHES` 未挂接不能作为 E 的已完成项；它属于官方支持但本步尚未覆盖的功能，必须登记为偏离或补上，不能在最终全能力结论里忽略。

## 五、F 备份恢复

### F1 backupData

RMT 对照方向正确：可见分片强引用、`parts_loaded_once`、协调器 part names/post task、未完成 mutation 过滤、`applyMetadataChangesToCreateQueryForBackup` 读取 columns/metadata，均是可接受的官方接续。

但 mutation 过滤的实际字段/序列化要用 SMT `backup()` 的格式与恢复路径核对；不能只因 `is_killed` 过滤通过就称 mutation 备份已完整。

### F2 attachRestoredParts

抽出的 `attachSharedPart` 已由普通 ATTACH 与 `attachRestoredParts` 共用，满足第 4 轮计划条件，不是恢复专用 multi。它统一了新块号、block lock、分区实例、metadata、通知和结果未知路径，方向正确。

仍需确认 RESTORE 输入目录的对象所有权和 `TemporaryFileOnDisk` 生命周期：结果未知时不得删除已经移动/发布的目标目录；发布失败时只能清理本次确实拥有的源目录/对象。`attachSharedPart` 的 source directory 不存在时，RESTORE 应报告明确的恢复失败，不应把它静默当成普通 ATTACH 并发消费。

### F3/F4

恢复协调锁、共享 Keeper 视图非空检查和 metadata 调整方向正确；`restore_broken_parts_as_detached` 的实现与对象保留路径仍缺确定性单测，不能仅凭代码引用基类就算覆盖。

## 六、未覆盖项分类

### 本步必须补或必须在最终门禁前完成

1. **A：pending 记录完整对象集合删除**（本轮阻塞项）。
2. **A：abort/read failure 与回包未知分类测试**，至少保证未知时不删对象、不丢记录。
3. **F：`restore_broken_parts_as_detached` 单测**，覆盖对象保留、共享 detached 状态和后续 ATTACH/DROP DETACHED。
4. **E：`SYSTEM STOP FETCHES`**：如果设计 11/13 的最终目标仍要求官方能力对齐，则本步补挂接；若用户明确接受偏离，才可移入偏离总账。
5. **stateless 全量**：设计要求的官方 stateless 全量仍需实际跑，并产出 SharedEngineReplacer 配置、`no-shared-merge-tree` 分类、故障点跳过与真实失败区分。

### 可登记为已知偏离（需最终报告明确）

- `ReadFromMergeTreeAtWorker` 无状态计算节点读表仍是桩；E 的副本缺块即时加载不等于 worker 能力完成。
- 轻量快照 BACKUP/RESTORE 未实现。
- Packed 分片仍拒绝；默认设置不用 Packed 不能消除能力偏离。
- custom key 无 GROUP BY 的专门行为测试本身可作为测试债；若官方语义并未要求不同实现，不应把它单独宣称为功能偏离，但必须补一个回归或在测试报告中明确未覆盖。

## 最终裁定

- 当前代码：**必须改**；
- 阻塞项：`dropCopiedObjects()` abort 后应以 pending 记录中的完整对象列表删除，并在全部对象确认删除前保留记录；同时区分 abort 未知/读取失败与已被 commit/reclaim 终局消费；
- B、C、D、E 的主体挂接方向可接受；
- F 的统一 ATTACH 发布器方向可接受，但需要恢复目录生命周期和坏分片 detached 测试；
- `SYSTEM STOP FETCHES`、stateless 全量及既有偏离需按“补实现或明确登记”进入最终验收门禁。
