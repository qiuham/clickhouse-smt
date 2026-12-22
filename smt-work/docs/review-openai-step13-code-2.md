# 第 13 步代码审查（二，2026-12-19）

## 结论

**必须改。**

第 1 轮指出的 A3/A4 已基本修好，A 的完整记录清单、三类 abort 结果、解析校验、in-flight 保护和回收器版本 CAS 当前方向成立。C/D、E、F 的第 1 轮问题也大多已处理，测试结果覆盖明显增加。

但当前仍有两个阻塞点：

1. **B 的 freeze 覆盖在 `transaction->commit()` 抛异常时无条件调用 `transaction->undo()`，没有区分确定失败和结果未知。** 这可能在盘事务已经提交、只是回包/确认失败时删除已发布的共享 shadow 对象，违反结果未知不得 undo 的总合同。
2. **M6 内联 `blobs.list` 文件的默认 BACKUP 仍失败。** 当前 64/0 等测试使用了 `allow_checksums_from_remote_paths=0` 绕过问题，但默认设置下 inline 阈值大于 0 的表不能 BACKUP。这是普通官方 BACKUP 功能的阻断级缺陷，不能以测试绕过或“已知缺口”放行最终实现；应采用用户批注的官方 checksum fallback，或明确把默认 BACKUP 能力列为用户接受的阻塞偏离。

## 一、A：第 1 轮阻塞项复核

### 1. `dropCopiedObjects()` 使用完整 Keeper 记录

已修复。abort CAS 后从记录内容取得完整 `(key,size)` 集合，再交给 `removeObjectsIfExist`，不再依赖易失的 `copied_objects` 内存列表。只有全部对象删除成功，才对 abort 后的记录实例执行 `CheckStat + Remove`；删除失败保留记录交回收器。

登记顺序也符合计划：记录先持久化，之后才执行 `copyObject`；记录更新带 version/CAS；记录解析对版本、类型、状态、记录 ID、数量、键和 EOF 做校验；登记失败不继续上传。

### 2. abort 三类结果

当前代码明确区分：

- `Won`：本事务取得同一记录实例的 abort 所有权，记录内容用于删除；
- `Terminal`：记录不存在或已换成其它实例，commit/reclaimer 已消费，当前事务不再碰对象；
- `Unknown`：Keeper 读失败、abort multi 回包未知且无法读回、记录解析失败，既不删对象也不删记录，交回收器。

这满足第 1 轮 A4 要求。回收器对 aborted 也先查 in-flight，删除带记录实例 CAS；提交/abort/reclaim 不按路径猜状态。`prepared` 超龄只是允许尝试回收，最终仍靠 `CheckStat`；不能把年龄当成功证明，当前实现的安全性来自 commit 同一记录检查。

需要保持的实现合同：

- `Set(aborted)` 后版本必须变化；
- abort 回包未知不能进入 Won；
- reclaimer 不能绕过 in-flight；
- commit 的记录检查失败不能发布分片；
- 普通未登记 INSERT/MERGE/PATCH/FREEZE/RESTORE 孤儿仍是正式缺口，不能把 A 报成全盘孤儿回收。

A 第 1 轮阻塞项已解决，未发现新的 A 逻辑阻塞。

## 二、B：冻结保护仍有结果未知漏洞

### 阻塞问题

`DataPartStorageOnDiskFull::freeze` 已正确限定为 Keeper metadata storage、无已有 `external_transaction`，并通过基类 `DataPartStorageOnDiskBase::freeze` 把文件操作交给同一盘事务；commit 成功后才调 callback，也没有改公共 `Backup.cpp` 或 `removeSharedRecursive`。

但当前代码形态是：

```cpp
try
{
    transaction->commit();
}
catch (...)
{
    transaction->undo();
    throw;
}
```

这违反项目在第 4.4、15.2 已定的盘事务合同：普通 `commit()` 抛异常时不一定代表确定未提交。Keeper/S3 可能已经完成了对象和 metadata 提交，客户端只是超时、断线或无法收到最终回包。此时无条件 `undo()` 会删除可能已经被共享 shadow 引用的对象。

### 要求

必须区分：

- **确定未提交**：才允许 `undo()`；
- **结果未知**：不得 undo，保留事务/对象交给现有证明和垃圾清理路径，并向调用者报告未知状态；
- **确定成功**：再执行 callback。

如果官方这条 `freeze` 调用合同只能使用 `commit()`，就需要在私有 Cloud override 中复用现有 metadata transaction 的结果未知/证明路径，不能自行把所有异常分类成可回滚。至少要有“提交后断线/回包丢失”的故障测试，验证共享 shadow 不被删除。

这一点与“失败只 undo 本事务”不同：只有**确定失败**才是失败；结果未知不能当失败处理。

## 三、C/D 复核

### C

第 1 轮提出的 C 问题已处理：

- mode 3/4 对显式远端盘的 Replicated 引擎保留，不再先强转 Shared；
- 删除了无条件提前 `generateRandomUUIDs()`；改写后由官方 UUID 处理路径负责；
- 未知 inline disk 类型、缺类型、未知包裹盘统一报错，不再静默按本地盘猜测；
- Alias 清列、Distributed 参数和三处 Shared 等价挂接保持在批准的 Cloud 清单内。

未发现新的计划级漏洞。内联盘和 Replicated database/ON CLUSTER 行为测试仍有未覆盖项，但代码审查中应继续保持“未测不等于官方已证实”。

### D

8 个变体的矩阵和两副本/重启/合并测试已补；Graphite rollup 明确属于引擎自身未验证行为，不算 SMT 代码漏项。C/D 可放行。

## 四、E：并行副本与 `SYSTEM STOP FETCHES`

第 1 轮要求已落实：

- `select_sequential_consistency` 早返回；
- custom key 多分片 warning；
- `setCurrentComponent` guard；
- 缺块走 `MergeTreeData` Cloud hook 和 `ReadFromMergeTree.cpp` 两处官方副本路径；
- `loadPartForDistributedRead` 使用同一 FetchGuard/`fetches` 集合，加载后 `forgetLoaded`；
- Busy 等待有 60 秒上限并检查 shutdown；
- 失败、记录过期或分区换代最终统一为 `NO_SUCH_DATA_PART`；
- `SYSTEM STOP FETCHES` 只停后台新加载和分布式读即时加载，删除、视图更新和其它清理仍继续。

没有发现新的逻辑阻塞。报告已诚实登记：同步 catch-up（激活、`SYSTEM SYNC REPLICA`、`select_sequential_consistency`）仍加载，这是当前选择的推断偏离；如果用户要求完全复制 RMT 的 STOP FETCHES 语义，应另行改，不应把它隐藏成已完全对齐。

`ReadFromMergeTreeAtWorker` 继续是无状态 worker 偏离，不应被 E 的副本路径测试覆盖掉。

## 五、F：备份恢复复核

F 的主要改动已经符合第 1 轮要求：

- `backupData` 按 RMT 采集可见分片、协调 part names/post task，并过滤 killed mutation；
- 恢复非空检查除本地 active size 外读共享 Keeper 集合，Keeper 非 `ZNONODE` 错误直接失败；
- ATTACH/RESTORE 共用 `attachSharedPart`，新块号、目录碰撞、锁、结构检查、通知和结果未知路径不再复制成恢复专用协议；
- RESTORE 入口加 `assertWritable`；源临时目录缺失报 `CANNOT_RESTORE_TABLE`；
- `restore_broken_parts_as_detached` 已有确定性测试，覆盖共享 detached、保留对象和后续 DROP/ATTACH 边界；
- mutation 备份过滤和“RESTORE 不重建 mutation、恢复分片数据”的测试已补。

F 目前未发现新的代码级阻塞。结果未知时 `TemporaryFileOnDisk` 不误删仍主要依赖事务 CAS 合同，需继续保留故障测试债，不能用普通成功测试替代。

## 六、M6：内联文件 BACKUP 修法评价

### 根因

报告已核实根因在官方：

`src/Backups/BackupEntryWithChecksumCalculation.cpp::calculateChecksumFromRemotePath` 按远程对象列表计算校验和；Keeper metadata 盘的 inline 小文件没有对象列表，因此对象总长度为 0，而逻辑文件长度非 0，触发 `UNEXPECTED_END_OF_FILE`。不是 `DiskObjectStorage.cpp:859` 的 inline 读取路径问题。

### 推荐修法：官方 checksum fallback

推荐用户批准的方案：在 `chooseChecksumCalculationMethod`（或它紧邻的官方选择函数）中，只有在“对象列表长度与逻辑文件长度不一致”时，退回官方已有的 `FromReading` 校验和计算路径，约 3 行、位于 `#if CLICKHOUSE_CLOUD`。

这个方案比表层关闭 `allow_checksums_from_remote_paths` 更合适：

1. 只修复 remote-path checksum 优化的前提被 inline 文件打破的情况；普通有完整对象列表的文件继续走官方快速路径；
2. 不改变所有 SMT 表/所有 BACKUP 请求的设置语义；
3. 不要求 `StorageSharedMergeTree::backupData` 了解盘层的 inline 表示；
4. 仍然使用官方已有的 FromReading 实现，不造新的 checksum 算法；
5. 逻辑条件是安全的：对象列表不能证明内容长度时，不应继续按空对象列表算校验和。

需要注意：不能只按“对象列表为空”无条件 fallback，空文件本身可能合法；应按逻辑文件长度与对象总长度比较，或使用官方函数已经提供的长度判定条件。还要确认该 fallback 对普通远程文件的流式读取、失败重试和 checksum 缓存行为沿用原有实现。

### 备选：表层关闭设置

在 `backupData` 里对开启 inline 的表强制 `allow_checksums_from_remote_paths=0` 不推荐：

- 这是表层改写调用者设置，超出 SMT backupData 的职责；
- 会让所有文件都走读取路径，损失普通远程对象的官方优化；
- 不能覆盖其它进入 BackupEntryWithChecksumCalculation 的调用路径；
- 容易形成 Cloud-only 的特殊设置语义，而不是修正官方 checksum 选择器的错误前提。

如果用户暂不批准改官方 Backups 文件，只能把“inline 阈值大于 0 时默认 BACKUP 失败”作为**明确阻断级偏离**，不能以测试命令显式设置 `allow_checksums_from_remote_paths=0` 冒充默认能力通过。

## 七、未覆盖项判定

- **必须补/必须在最终门禁处理**：B commit 结果未知不 undo；M6 默认 inline BACKUP 修复或用户正式接受阻断缺陷；官方 stateless 全量（仍未跑）。
- **已补**：A 完整对象集合、abort 三分支、坏记录解析、in-flight、E stop fetches、F detached 恢复、mutation 备份、D 矩阵。
- **正式偏离**：无状态 worker 桩、轻量快照、Packed 分片、普通写入未登记孤儿；同步 catch-up 不受 STOP FETCHES 影响。custom key 无 GROUP BY 属已有 RMT 同路径行为，保留为测试债即可。
- **测试债但不阻塞代码放行**：A Unknown 故障注入、A aborted/in-flight 精确竞态、E 60 秒 Busy/shutdown 故障注入、F 结果未知 TemporaryFileOnDisk 故障注入、Replicated database/ON CLUSTER 两个挂接行为测试。它们需列最终验收清单，不能删掉。

## 最终裁定

- 当前代码：**必须改**；
- A 第 1 轮阻塞项：已解决；
- B：必须修正 commit 异常的结果未知处理，禁止无条件 `undo()`；
- M6：推荐批准官方 `BackupEntryWithChecksumCalculation` 的长度不一致 → `FromReading` fallback；不推荐表层强制关闭 `allow_checksums_from_remote_paths`；在修复或用户明确接受前，默认 inline BACKUP 仍是阻断项；
- C/D/E/F：主体可接受，未发现新的必须改逻辑；
- stateless 全量仍是最终门禁，不应由本轮 step13 自写测试替代。
