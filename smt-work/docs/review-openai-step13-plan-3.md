# 第 13 步计划审查（三，2026-12-19）

## 结论

**必须改。**

第 2 轮的大方向改对了：A 不再把表层发布语义塞进盘层；F.2 不再错误复用没有活动事务的 `commitPart`；E.4 不再改无状态工人 `ReadFromMergeTreeAtWorker`，而是接官方副本读路径；偏离总账也补上了 agy 指出的四项。

但 A 仍有一个新的严重竞态：当前 `dropCopiedObjects()` 写成“先删 S3，再删 pending 记录”，与计划允许的提交并发不安全，可能删掉已经被提交 multi 发布的对象。这个问题必须在计划中先改清，不能留到实现时自行决定。

另外，普通 INSERT/MERGE/PATCH/FREEZE/RESTORE 未登记孤儿被正式登记为缺口是诚实的，但这意味着第 13 步不能宣称完整闭合对象生命周期；该缺口和 Packed、轻量快照、无状态工人等偏离必须在最终验收门槛中明确为“用户接受的偏离”或继续阻塞。

## 一、A：第 2 轮条件是否满足

### 1. 纯盘层 pending 记录方向正确

第 2 轮去掉表根 metadata czxid、目标分片发布状态和 `_transactions` 反向语义，改成盘层 `pending_copies`，这部分满足上一轮的主要条件：

- 盘层不再伪造自己能判断表层发布的事实；
- `_transactions` 普通盘事务证明和复制对象待定记录分开；
- 提交和回收用同一 pending 记录做 Keeper CAS，理论上可以形成提交/回收二选一；
- 不自造扫桶协议，并把普通写入孤儿缺口说清楚。

“提交 multi 带 `CheckStat(record)+Remove(record)`、回收 multi 带同一检查并入 dead”在**提交路径确实总是带该记录、记录创建/更新与对象事务身份绑定、且所有回收者都只通过这一 CAS**的前提下是成立的。提交成功和回收成功不能同时发生，提交 multi 结果未知也不能被当作未提交。

但计划还需把这三个前提写成硬约束：

1. `copy_record` 必须在所有待复制对象写入前持久化，登记失败不得继续 `copyObject`；
2. 记录更新、重放替换和提交移除必须带记录实例版本/czxid，不能只按路径；
3. 任何“已发出过 commit/tryCommit 的事务”都不得被 `dropCopiedObjects()` 直接走普通删除路径，必须先经过同一 pending 状态/CAS 终局。

### 2. `dropCopiedObjects()` 先删 S3 再删记录是错误的

当前第 2 轮文字是：

> 先 `removeObjectsIfExist(copied_objects)` 删 S3 成功，再 `tryRemove(record, version)`；S3 删除失败保留记录交给回收器。

这会产生以下竞态：

1. 事务 A 已登记 pending record，并已经发出 `commit()`；
2. 进程因为重放/异常路径进入 `dropCopiedObjects()`，先删除 S3 对象；
3. 事务 A 的提交 multi 随后在 Keeper 成功，发布分片并删除 pending record；
4. 已发布分片引用的对象已经被删，造成确定性数据损坏。

即使某些调用点在当前实现中“通常”只用于已确认失败的重放，也不能用调用习惯替代协议保证；计划还明写了结果未知和跨重启清理，必须按最坏竞态设计。

推荐的最小改法有两种，优先第一种：

- **优先：** `dropCopiedObjects()` 先用记录实例 CAS 把记录从 `prepared` 转成不可提交的 `aborted` 状态，或以一个带状态的原子 multi 取得“放弃所有权”；提交 multi 必须 `CheckStat(record, state=prepared)`，看到 aborted 就拒绝。CAS 成功后再删 S3；删 S3 失败保留 aborted 记录，交垃圾回收器入 dead，不能先删除追踪记录。
- **备选：** 若沿用 `Remove(record)`，必须证明该调用点在整个生命周期内不可能有已发出的 commit/tryCommit，并把这个证明写成函数契约和故障测试；不能只依赖“这是 replay 前清理”。记录删除后发生进程崩溃还会丢失对象追踪，因此也不如显式 aborted 状态安全。

不能改成“先删 record 再删 S3”而不增加 aborted/dead 追踪，因为中间崩溃同样会造成未记录对象。正确顺序应是：**先取得不可提交的终局状态，再删除 S3；删除失败则保留终局记录，交 dead 队列。**

因此，第 2 轮 A 条件**尚未满足**。

### 3. 年龄下限不是安全证明

`in_flight_copy_records` 和 `old_transactions_delay_sec`/会话超时年龄下限只能降低误抢概率，不能替代 pending 记录的 CAS 状态：

- 进程崩溃后内存集合消失；
- Keeper 请求可能已在服务器排队或已成功但回包丢失；
- 旧事务可能比年龄下限更久才得到处理。

年龄只能作为调度条件，不能作为“可以删除对象”的判定。当前计划第 5 点应明确这一点。

## 二、B、C、E、F 的第 2 轮改动

### B：freeze 覆盖

用户批准的做法仍成立，上一轮结论不变。官方源码确认：`IDataPartStorage::freeze` 是虚函数，`DataPartStorageOnDiskBase::freeze` 已使用 `ClonePartParams.external_transaction`，`DataPartStorageOnDiskFull` 即使是 `final` 也可以新增 override。

当前计划的限制是正确的：只对 `MetadataStorageFromKeeper` 生效；已有 external transaction 不套第二层；传空 callback 给基类；事务 commit 成功后再调原 callback；`freezeRemote` 不顺带改；失败不调用共享目录递归删除。

仍需注意：事务 commit 和 callback 不是一个原子动作，callback 失败只能报告“盘事务已提交、metadata callback 未完成”，不能伪装成完整 FREEZE 失败后再删除共享 shadow。这个错误合同应进入测试和错误处理说明。B 本身不再阻塞。

### C：引擎转换

第 2 轮内容没有新问题。`cloud_mode_engine` 0–4 语义仍与官方 Settings 说明一致；显式 `disk/storage_policy` 再经 context 确认真远端盘的判据符合用户裁定。

保持以下限制：

- 默认解析到远端盘不能算“显式”；
- `disk()` 内联定义要区分真实远端盘和普通磁盘；
- Alias 清除不接受的列、索引、约束、投影和设置；
- 三处 Shared 认领继续标【推断】，只扩等价族识别，不改变普通 Replicated 语义；
- 内部 CLONE/RESTORE/ATTACH 和临时表不能二次转换。

### E：改挂官方副本路径

第 2 轮从 `ReadFromMergeTreeAtWorker` 改到 `MergeTreeData` Cloud 虚钩子和 `ReadFromMergeTree.cpp:4998/:2421`，方向正确，也更符合“无状态工人桩”和“副本缺块报 `NO_SUCH_DATA_PART`”的边界。

需要保留三项实现约束：

1. 虚钩子只能在完整副本读路径触发，不能被无状态 worker 路径误用；
2. `:6577` 的 deferred FINAL 修复必须避免把当前不支持的 worker 计划误放行，但不能借此额外拒绝官方已支持的 JOIN、IN、采样键和计划式能力；
3. 即时加载必须用 part 记录的版本/czxid、表代和分区实例；记录过期或加载失败只返回可重规划的 `NO_SUCH_DATA_PART`，不能返回部分结果。

E 的实现位置可以放行，新增虚钩子仍应标【推断】。

### F：ATTACH 模式

第 2 轮把 `attachRestoredParts` 改为 ATTACH 模式，解决了 `restorePartFromBackup` 产出的 `tmp_restore_*` 已经是已提交目录、不能再交给 `tryCommitTransaction` 的实际问题，方向正确。

但“ATTACH 模式”不能只理解为复制几行 `moveDirectory + Create(parts)`；必须复用现有 ATTACH 的统一发布 helper，确保包含：

- 新块号、分区实例和块号锁；
- `deduplication_hashes`/记忆 ID；
- metadata/version 文件和逐文件/blobs.list 两种盘格式；
- 表层发布结果未知的记忆 ID 栅栏；
- 目标目录碰撞和恢复临时目录的所有权；
- detached 恢复状态；
- `TemporaryFileOnDisk` 在“已发布但回包未知”时不删除最终目录。

当前报告已经写“统一发布器、不是恢复专用协议”，这一点满足上一轮条件。F 不再有新的计划级阻塞，但实现前要把复用的具体 helper/调用点写清楚。

## 三、第三节偏离总账逐条复核

### 1. A pending_copies 协议无官方痕迹

**可接受，继续标【推断】。**

这是闭源 garbage-cleaner 的必要补足；使用独立目录比反向复用 `_transactions` 安全。不能把目录名、格式或执行者分工写成官方行为。

### 2. 普通 INSERT/MERGE/PATCH/FREEZE/RESTORE 未登记孤儿不覆盖

**可以登记为偏离，但不是自动放行生产的理由。**

这比伪造“扫描所有 S3 对象必安全”诚实，也符合“不自造没有官方依据的扫桶器”。但第 13 步是最后一步，若目标是最终生产闭环，用户必须明确接受这个缺口，或者扩大 pending 证明覆盖范围。最终报告必须写“跨格式复制对象可回收，普通未登记孤儿不保证可发现/回收”，不能写整体对象生命周期闭合。

### 3. B freeze 覆盖无公开直接实现

**可接受。**

它是用户明确批准的、利用官方 external transaction/Backup 分支的最小 Cloud 挂接，不是自造通用删除语义。

### 4. C convert/allowPreserveEngine 具体实现无公开源码

**可接受。**

设置的 0–4 语义是官方；函数实现、调用点和显式远端判定是闭源恢复/推断，需保持标记。

### 5. C 三处 Shared 认领无公开痕迹

**可接受。**

属于 SMT 被剥内容必须接回的最小等价识别。不得扩展成普通 Replicated 的新行为。

### 6. E 副本缺块虚钩子和即时加载入口无公开细节

**可接受。**

用户已决定缺块即时加载；改挂完整副本官方路径比改 worker 桩更贴近官方。虚钩子名、调用细节和 `loadPart` 组合继续标推断。

### 7. F 备份恢复中的 SMT 特有部分是推断

**可接受，但必须按统一 ATTACH 发布器实现。**

RMT 的协调、可见分片、post task、恢复锁是官方可照部分；共享视图非空检查、mutation entry 读取以及 SMT 盘对象证明是私有结构的必要接续。RMT 不恢复 mutations 的事实已补入，不构成偏离。

### 8. 官方文件改动清单

**可接受。**

B 改 `DataPartStorageOnDiskFull`、C 改 `InterpreterCreateQuery` Cloud 块、E 改 `MergeTreeData`/`ReadFromMergeTree` 的挂接位置，均与当前官方结构对齐。A/F 继续放在 SMT 私有文件，不改公共 `DiskObjectStorageTransaction`/`Backup.cpp`，符合项目约束。

### 9. 无状态计算节点读表未实现

**可登记偏离，但需明确不属于本步已完成的“官方全能力”。**

官方闭源 worker 线的桩仍是 `canCreateFrom=false`。如果项目决定本步只做 SMT 副本路径，保留该偏离可以；但不能用 E.4 的副本即时加载宣称无状态 worker 也已照官方。设计 5.15 已将其作为独立无状态工人线，最终报告需单列。

### 10. 轻量快照备份未实现

**可登记偏离；若“第 13 步最后一步”要求覆盖设计 5.14，则必须另行补实现或取得用户明确接受。**

普通 BACKUP/RESTORE 与轻量快照不是同一功能。保留 `BackupLightweightSnapshot` 桩不能算已完成官方备份能力，只能算“普通备份恢复完成，轻量快照未实现”。

### 11. Packed 分片不支持

**必须单列为用户接受的官方能力偏离；不能只藏在风险中。**

官方 Cloud 支持 Packed 相关路径，而当前 SMT 在 `SharedMergeTreePartitionCommands` 明确拒绝 Packed。默认设置不用 Packed 不能消除能力偏离；用户或部署配置一旦启用 `min_*_for_full_part_storage`，行为就不是官方一致。B 的 freeze 只覆盖 Full 也不能改变这一结论。

如果用户没有明确接受，最终验收不得称“官方全量对齐”；最小计划补法是把 Packed 作为独立未实现项、禁用条件和测试分类写入最终发布门禁。

### 12. 官方 stateless 全量及前序遗留偏离

**必须执行，不能只登记。**

设计稿第 11/12.2 已要求官方 stateless 全量，当前第 2 轮已经把它列入第 13 步验收，这是正确处理。必须保证最终报告实际给出：

- SharedEngineReplacer 配置；
- `no-shared-merge-tree` 失败分类；
- 官方故障点/标签导致的跳过与真实实现失败区分；
- 第 10、11、12 步遗留偏离逐项结果。

不能用 step13 自写测试替代这道回归门。

## 四、还需补充的偏离/边界

1. **A 的 `dropCopiedObjects` 取消路径与提交路径必须显式引入 pending 状态/终局 CAS。** 这是当前计划唯一新的正确性阻塞。
2. **A 的普通写入孤儿缺口要进入发布门禁。** 若用户接受，最终报告必须明确只保证 `copyObjects`；若不接受，不能最终放行。
3. **Packed 拒绝与轻量快照、无状态 worker 三项不能合并成“测试债”，它们是功能偏离。**
4. **F 的 ATTACH helper 复用点需在实现计划中写出**，否则容易重新复制一套恢复专用 multi。

## 最终裁定

- 当前第 13 步计划：**必须改**；
- 阻塞原因：`dropCopiedObjects()` 先删 S3 后删 pending record 的提交竞态；必须先取得不可提交的 aborted/终局 CAS，再删对象，失败保留记录交 dead 队列；
- B：用户批准的 `DataPartStorageOnDiskFull::freeze` 事务分支成立；
- C：显式 disk/storage_policy + context 真远端盘判据成立；
- E：MergeTreeData 虚钩子 + ReadFromMergeTree 官方副本路径成立，不再动 `ReadFromMergeTreeAtWorker`；
- F：ATTACH 模式方向成立，但实现必须复用统一 SMT ATTACH 发布器；
- 普通未登记孤儿、无状态 worker、轻量快照、Packed 是正式偏离，不得在最终报告中冒充官方能力。
