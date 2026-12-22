# 第 13 步（最后一步）计划审查（2026-12-19）

## 结论

**必须改，暂不放行。**

计划覆盖了最后一步的主题，但 A 的结果未知判定、B 的挂接位置、C 的 `allowPreserveEngine` 判据，以及 E/F 的官方覆盖范围仍有会造成误删、错误改写或功能漏项的关键问题。第 13 步不是“按当前五块直接实现后再补测试”，应先改计划和用户裁定，再开始代码。

审查对照：总设计稿第 2.4、4.4、5.14、5.15、11、14、15.2 节；乙线和丙线设计稿；官方 HEAD `ddbaab538`。

## A. 孤儿复制对象回收

### 结论：当前 `_transactions` 方案不成立，不能按“记录在 = 未提交”判定

计划第 13 步 A1–A3 把复制键列表写入 `_transactions`，在表层 multi 中用 `CheckStat(记录)+Remove(记录)` 消费，并规定：

- 记录还在 = 没提交、可回收；
- 记录不在且父实例 czxid 相同 = 已提交。

这个方向有两个逻辑漏洞：

1. **消费 Remove 失败会把已提交事务伪装成未提交。** 盘层对象发布已经成功，表层 multi 也可能已经成功，但 multi 中的 `Remove(_transactions/...)` 因 Keeper 断线、版本冲突或节点删除失败而没有完成。记录仍在不能证明表层没有引用对象。尤其结果未知时，`CheckStat+Remove` 本身是同一笔 multi 的一部分，回包未知时既不能把记录在解释成未提交，也不能把记录不在解释成已提交。
2. **记录不在也不是充分的成功证明。** 记录可能被已有 `cleanupOldTransactions`、服务器清理或另一清理执行者删除；若没有与原盘事务证明、表层发布节点和对象引用的同一验证域绑定，不能仅凭父节点 czxid 或记录消失判定对象已被提交。

这和总设计稿第 4.4、15.2 已定的边界冲突：`_transactions` 是盘事务提交证明，不是一个可直接扩展成“表层复制对象所有权及终局状态”的孤儿标记；第 4.4 的结果未知不能删对象，第 15.2 要求用证明终局，而不是用年龄或单个节点存在性猜测。第 14 节还明确记录了普通 `commit()` 结果未知的独立清理责任，不能把两个语义含混在同一树上。

### 更贴近现有设计的落法

推荐把 A 改成“持久复制对象待定证明 + 统一终局判定”，而不是“按 `_transactions` 节点存在性判定”：

1. 继续复用已有 `_transactions` 的**盘事务证明**，但复制键列表必须作为带版本、事务 ID、表身份/表代、目标分片身份的附加证明；不能只写裸键列表，也不能让普通 `cleanupOldTransactions` 把它当普通证明直接删除。
2. 证明记录必须有明确状态域：`prepared / table_commit_unknown / committed / confirmed_not_committed`，或者等价的不可混淆编码。`prepared` 和记录存在都只能表示“尚未完成终局判定”，不能表示未提交。
3. 表层 multi 消费记录后，必须能在同一验证域内核对目标 `parts`/`blobs.list`/对象引用；**只有确认目标没有发布、且盘事务也确认未提交时**，才把键转入 `_blob_manager/dead`。结果未知继续保留。
4. “入 dead + 删除证明”必须是带表代、盘事务实例和记录 czxid 的 CAS multi；删除记录失败不得改变对象安全结论。入队失败也不能先删证明。
5. 服务器 `cleanupOldTransactions` 和独立程序不能各自按键值猜状态。应共用一个明确的判定函数和记录版本/类型；普通盘事务证明与复制对象待定证明至少要有不可能误分类的记录类型/版本。独立程序扫描退役副本遗留可以保留，但不能让两个执行者都对同一记录执行无条件消费。
6. 设计稿第 4.4、6.5 和第 13 步 garbage-cleaner 的“死对象队列”路径应是最终回收器。孤儿程序负责发现和生成待删记录，BlobKiller 负责实际删除；不能把独立程序直接删 S3 作为新路径。

因此，**执行者推荐“服务器内统一处理当前服务/当前盘的未决证明，garbage-cleaner 处理跨重启、退役副本和长期未决记录”**。但服务器 `cleanupOldTransactions` 只能处理它能证明属于本实例且可安全终局的记录；不能靠“自己命名空间”直接判孤儿。独立程序不应成为唯一执行者，也不应绕过现有死对象队列。

### A 必须补的测试

当前 step13-gc 还缺以下明确断言：

- 盘事务成功、表层 Remove 回包丢失：对象不得进入 dead；
- 盘事务和表层 multi 都成功但记录清理失败：对象不得误删；
- 盘事务明确未提交、记录仍在：最终进入 dead 并由 BlobKiller 删除；
- 两个清理执行者并发处理同一记录：至多一个取得 CAS，另一个不得改变结论；
- 服务器重启、旧副本退役后仍能发现；
- 已发布后被合并/drop 的对象只在真实 metadata/refcount 不再引用后回收。

## B. 共享 shadow 保护

### 结论：推荐事务分支，但当前计划的类和方法挂接不成立

官方 `Backup()` 的公开路径已经清楚：传入 `disk_transaction` 时走 `BackupImpl` 事务分支，不建立 `CleanupOnFail`；不传事务时，非 zero-copy 盘会用 `removeRecursive(destination_path)`。Keeper 盘当前 `supportZeroCopyReplication() = false`，所以共享 shadow 下失败清理确实有误删风险。

但计划写“覆盖 `DataPartStorageOnDiskFull::freeze`”存在结构问题：官方 HEAD 的 `DataPartStorageOnDiskFull` 是 `final`，其头文件没有 `freeze` 方法；当前 `Backup()` 也不是通过这个类提供的 `freeze` 虚接口来选择事务分支。不能把一个不存在的官方挂接点当成实现计划。

两种方式的取舍：

- **首选：在 SMT 私有 FREEZE/备份入口取得盘事务，并把同一个事务传入官方 `Backup()`。** 这是最贴近官方已有语义的方式：官方已经明确为 `disk_transaction` 设计了无 `CleanupOnFail` 的路径；只需找到真正的 SMT FREEZE 调用边界，必要时增加最小的 Cloud 私有挂接，而不是覆盖不存在的 `DataPartStorageOnDiskFull::freeze`。
- **不推荐：改盘层 `removeSharedRecursive`。** 当前 Keeper 盘并不走 zero-copy 分支；即使强行在盘层按共享路径保护，也无法可靠区分本次 Backup 写入和其它副本/其它备份留下的目录内容，且会改变通用递归删除语义，影响 drop、清理和恢复路径。

B 计划必须补：实际调用链、事务生命周期、每个分片/每个备份目标的事务边界、失败时只回滚本事务对象，以及不传事务的官方路径不会被误改。用户问题 B 的推荐答案是：**选事务分支；但先改成真实的 SMT/Backup 调用挂接点，不接受当前 `DataPartStorageOnDiskFull::freeze` 表述。**

## C. `convertTableEngineForCloud` / `allowPreserveEngine`

### 官方语义

官方 `Settings.cpp` 对 `cloud_mode_engine` 已给出完整 0–4 定义：

- `0`：允许一切，不改写；
- `1`：改写为 `*ReplicatedMergeTree`；
- `2`：改写为 `SharedMergeTree`；
- `3`：改写为 `SharedMergeTree`，**除非用户显式指定 remote disk**；
- `4`：模式 3 加上 `Distributed` 改为 `Alias`，Alias 指向 Distributed 的目标本地表。

计划对 0–4 的大方向正确，但仍有三处必须改：

1. **模式 3 的例外不能按“storage_policy/disk/remote 参数三点”宽泛判定。** 官方说明是“explicitly passed remote disk is specified”。解析出的 storage policy、默认策略里包含远端盘、或普通 `disk` 参数，不等于用户显式指定了 remote disk。`allowPreserveEngine` 必须基于 AST/解析阶段的“用户显式 remote disk”事实，不得把解析后的存储结果反推为显式输入。
2. **模式 1 和模式 2/3 的变体映射必须逐一沿官方引擎族规则核对。** 不能只“直接改引擎名”而漏掉 Replicated 变体、参数/构造参数和 `Distributed` 的目标关系。8 个 Shared 变体注册齐全不等于 `*ReplicatedMergeTree` 和所有基类/变体的映射已经齐全。
3. **调用点不能只写 `doCreateTable/doCreateOrReplaceTable`。** 计划需要列出所有构造路径，包括普通 CREATE、CREATE OR REPLACE、带 SELECT/POPULATE、ATTACH/恢复建表和内部 CREATE 路径，并明确哪些路径不应再次改写。必须保证一次查询只转换一次，避免内部 `CLONE AS`/RESTORE 生成的 CREATE 或替换查询二次改写。

用户问题 C 的推荐答案：**`allowPreserveEngine` 只认 AST 中显式指定的 remote disk（以及官方函数实际定义的同等“显式 remote disk”事实），不认泛化的 storage_policy/disk/remote 三者。** 若官方剥离内容能恢复，应优先恢复其原判据和原调用点；找不到时把新增判据标【推断】，不能把三点写成已定官方行为。

## D. 变体

8 个 Shared 变体的注册、解析和构造分派已核实齐全，计划“不改代码、补验收”方向可以保留。

但测试不能只验证建表和写入，还要覆盖每个变体的：元数据参数比较、合并、OPTIMIZE FINAL、重启/接管、两副本看到同一虚拟分片，以及 `cloud_mode_engine = 1/2/3` 的对应族转换。变体测试应与 C 的映射表绑定，避免“注册齐全但转换漏项”。

## E. 并行副本

### 结论：当前计划漏掉设计稿已经要求的官方能力

计划只补自定义键多分片 `LOG_WARNING` 和 `setCurrentComponent` guard，并声称 `make_distributed_plan` 本步不做。但丙线设计稿明确收回了“比官方保守”的限制：任务协调、自定义键、采样键、JOIN、`IN` 子查询和计划式并行副本都应照官方开放；它把 `make_distributed_plan` 列为唯一仍待用户定的偏离，而不是已决定不做。

因此当前 E 有两种合法方向，必须在计划中明确：

- 若用户决定保留 D1 偏离，必须把它登记为“官方支持、我们暂不支持”的明确未决项，并从“最后一步收尾”改成单独延期，不能写成已完成的官方对齐；
- 若按丙线推荐照官方，必须补 `make_distributed_plan`、计划序列化、JOIN 两侧、`IN` 子查询和 follower/initiator 的全部入口审查，而不是只补 warning 和 guard。

按项目原则“官方支持的不能自行拒绝”，我的推荐是**不在计划中自造拒绝；至少先恢复官方计划式路径的挂接和测试**。另外，`getStorageSnapshot()` 的 session/首次加载 guard、旧分析器 initiator 路径、follower 路径、custom key 多分片 fallback 必须逐一核对，不能用一条 P1–P10 冒烟测试代替。

## F. 备份恢复

### 目前已接上的官方部分

F1–F4 选择的基本官方对照正确：

- `backupData` 参考 RMT 的 `getVisibleDataPartsVector`、`backupParts`、`addReplicatedDataPath`、`addReplicatedPartNames`；
- `restoreDataFromBackup` 参考恢复协调锁、非空检查、`restorePartsFromBackup`；
- `attachRestoredParts` 参考 `ReplicatedMergeTreeSink::writeExistingPart`；
- metadata 调整参考 `applyMetadataChangesToCreateQueryForBackup`。

### 必须补的遗漏和边界

1. **backupData 不能只写 parts。** 官方 RMT 还把未完成 mutation 的备份条目交给协调器；当前计划应明确 SMT 是否已有自己的 mutation 条目格式、如何转成 backup 版本，以及恢复时如何应用/忽略它。不能只因 SMT 的 mutation 逻辑不同就静默漏备份。
2. **共享盘备份必须明确对象所有权。** `backupParts`、跨格式物化、blobs.list、临时对象和结果未知路径都必须走第 12 步/第 13 步的对象守卫；禁止沿普通 Backup 的硬链接/共享对象假设，不能让恢复失败清理递归删掉其它副本的 shadow。
3. **`attachRestoredParts` 的 `writeExistingPart` 不是自动完成证明。** 需要确认恢复 part 的文件清单已物化到 SMT 目标盘、part 的 metadata/version 文件符合当前表结构，发布失败和结果未知分别如何交给 `_transactions`/garbage-cleaner；否则只是把 RMT 的 sink 名字换过来。
4. **RESTORE 建新表与恢复到既有表要分开。** `is_restore_from_backup`、table UUID、metadata/columns、共享存储代和 `restore_lock` 的生命周期必须在计划里逐项写出；恢复上下文不能靠普通 CREATE 二次推断。
5. **官方 Backup 的分区/空表/坏分片/恢复为 detached 行为要逐项映射。** `restore_broken_parts_as_detached` 不能只写“进入共享 detached/”，必须说明对应 Keeper 状态、对象保留和后续 DROP DETACHED/清理路径。
6. `applyMetadataChangesToCreateQueryForBackup` 失败时官方 RMT 是记录日志并继续；SMT 读取共享 metadata 失败时是否继续必须明确，不能一边把它作为恢复正确性的必需数据，一边沿用静默继续。
7. BACKUP/RESTORE 与并行副本、正在合并、正在 DROP/REPLACE、表被摘除的并发边界，以及两副本同时恢复，需加入测试；当前三项测试不足以证明这些接口接续官方语义。

## 三个用户问题的推荐

1. **孤儿回收执行者：** 服务器 cleanup 负责当前盘可确认终局的未决证明；独立 `shared-merge-tree-garbage-cleaner` 负责跨重启、退役副本和长期孤儿发现；两者共用同一判定/入队库，但不按“记录存在”直接判孤儿，不直接绕过 `_blob_manager/dead`。
2. **B 保护方式：** 选官方 `Backup()` 已有的 `disk_transaction` 分支；把事务取得和传递挂在真实 SMT FREEZE/备份入口，不能写成不存在的 `DataPartStorageOnDiskFull::freeze` 覆盖。不要改通用 `removeSharedRecursive` 语义。
3. **`allowPreserveEngine` 判据：** 只认用户在 AST 中显式指定的 remote disk；不把 storage policy、普通 disk 参数或解析后的远端存储泛化为显式 remote disk。先恢复/核对官方被剥离函数的原判据和所有调用点。

## 最终裁定

- 第 13 步计划：**必须改**；
- A：当前 `_transactions` 消费和“记录在即未提交”规则撤回，改为带类型/版本/表代的持久证明，终局确认后才入死对象队列；
- B：保留事务分支方向，改真实挂接点，拒绝当前 `DataPartStorageOnDiskFull::freeze` 表述；
- C：按官方 0–4 语义修正，`allowPreserveEngine` 只认显式 remote disk；
- E：不能把官方计划式并行副本默认为“不做”，需用户明确接受偏离或补齐；
- F：补 mutation、对象所有权、恢复上下文、失败/未知结果和并发边界后再实现。

本轮只写审查报告，未修改代码、未编译、未运行测试。
