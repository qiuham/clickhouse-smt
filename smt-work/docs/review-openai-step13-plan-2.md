# 第 13 步计划审查（二，2026-12-19）

## 结论

**放行。**

第 1 轮指出的 A–F 主要问题已经处理；用户已经定下 B、C、E 的关键方向，当前计划没有再发现足以阻挡进入实现的逻辑漏洞。第三节列出的 8 项中，绝大多数是闭源部分没有公开痕迹而必须自行补齐的挂接，不是“违反官方”；但 A 的覆盖范围、E 的工作节点能力边界、F 的恢复发布路径必须按下面的条件执行，不能把推断写成官方事实，也不能以自造第二套发布/清理协议替代已有通用路径。

本轮只审计划，未改代码、未编译、未运行测试。

## B：`DataPartStorageOnDiskFull::freeze` 覆盖是否成立

**用户批准的做法成立。**

第 1 轮对“`DataPartStorageOnDiskFull` 没有 `freeze`”的质疑已被官方源码核正：

- `IDataPartStorage::freeze(...)` 是虚函数；
- `DataPartStorageOnDiskBase::freeze(...)` 已实现该虚函数，并已读取 `ClonePartParams.external_transaction`；
- `DataPartStorageOnDiskFull` 虽是 `final`，仍可在自身类中新增 `override`，不需要再派生；
- 基类当前把 `params.external_transaction` 传给 `Backup(...)`，官方 `Backup()` 走 `if (disk_transaction)` 分支，不创建失败时的 `CleanupOnFail`；
- `external_transaction` 分支的目录和文件操作也都写入同一个盘事务。

因此，在 `DataPartStorageOnDiskFull.{h,cpp}` 的 `#if CLICKHOUSE_CLOUD` 中新增 `freeze` 覆盖，限定 Keeper 盘，并在 `DataPartStorageOnDiskBase::freeze` 完成后由调用方提交 external transaction，**结构上是可行的官方挂接**。

计划中以下边界必须保留：

1. 只有底层 metadata 确认是 `MetadataStorageFromKeeper` 时才启用；普通本地盘、普通 S3 盘和其它 metadata 类型照旧走基类。
2. 已有 `params.external_transaction` 时不能再套第二个事务，直接走基类路径。
3. 基类调用时传空 `save_metadata_callback`，先完成并提交盘事务，再调用原 callback。否则 callback 失败会在事务仍未提交时制造半冻结语义。
4. 失败路径只能回滚当前 transaction 的对象，不能调用 `removeRecursive`/`removeSharedRecursive` 清理共享 shadow。
5. 必须确认 callback 所属的 metadata 提交与 FREEZE 调用方的事务顺序；“commit 后回调”只能表示盘事务先落地，不能把 callback 失败伪装成整个 FREEZE 原子成功。
6. `freezeRemote` 不应被这项改动顺带改变；它是另一条官方路径，除非实际调用链证明 Keeper 共享 shadow 会经过它。

用户选的“事务分支”优于改 `removeSharedRecursive`：后者无法可靠区分本次 Backup 写入与其它副本写入，且会改变通用删除语义。B 不再是计划阻塞项。

## C：`cloud_mode_engine` 和 `allowPreserveEngine`

用户给出的最终判据可以接受：

- `cloud_mode_engine = 0`：不改；
- `1`：改为 `*ReplicatedMergeTree`；
- `2`：改为 `SharedMergeTree` 族；
- `3`：同模式 2，但用户明确写了远端 `disk` 或 `storage_policy`，并且通过当前 context 解析后确认确实有远端盘时保留原引擎；
- `4`：模式 3 加 `Distributed -> Alias`。

这里的“显式”必须仍然来自 AST/解析事实，不能因为默认 storage policy 最终解析到了远端盘就当作用户显式指定。内联 `disk(...)` 的处理可纳入同一判据，但要区分真正的远端盘类型和仅仅有远端参数的普通磁盘配置。

`Distributed -> Alias` 清除 Alias 不接受的 columns、索引、约束、投影和多余设置，这个方向合理；提取 `Distributed` 的目标 database/table 时要保留 `currentDatabase()` 解析和参数数量/类型错误，不要用字符串切分静默接受坏 AST。

三处 `InterpreterCreateQuery.cpp` 挂接（Shared 前缀的设置读取、Shared storage cast、Shared UUID 检查）可作为把官方剥掉的 SMT 族认领回来所需的最小补丁，但要继续标为“闭源函数被剥后的推断挂接”，不能称为开源官方已有行为。调用点还必须保证：内部 CLONE AS、RESTORE 生成的 CREATE 不被再次转换，ATTACH/临时表按计划门控。

## 第三节 8 条清单逐条判断

### 1. A 协议没有公开官方痕迹

**可接受，但必须继续标【推断】。**

官方可确认的是 garbage-cleaner 程序入口和现有死对象队列/`_transactions` 盘证明；`pending_copies` 的具体目录、记录格式和执行者分工没有公开源码。第 1 轮已把它从 `_transactions` 的反向语义中拆出来，改为独立 pending 记录，这是更安全、也更接续现有设计的落法。

实现时不能只靠年龄判孤儿：

- 提前登记必须是持久 Keeper 写，登记失败不能继续复制；
- 提交 multi 与回收 multi 必须对同一记录做 CAS/版本核对；
- 结果未知时不能入 dead；
- 只有目标分片未发布、盘事务也确认未提交，才入 `_blob_manager/dead`；
- `Create(dead)` 和 pending 记录删除要在同一安全收尾事务中完成，失败时保留 pending；
- 服务器后台和程序入口共用判定库，但不能各自按记录存在性直接消费。

这些是逻辑安全条件，不是要求另造线 C 的 `/gc/epoch` 方案。

### 2. A 只覆盖跨格式 `copyObjects`，不覆盖普通 INSERT/MERGE 上传孤儿

**必须在计划中改清楚，不能作为最后一步的无条件完成。**

总设计稿第 4.4 的结果未知边界不只发生在跨格式 `copyObjects`；普通 INSERT、MERGE、PATCH、FREEZE/RESTORE 也可能在上传对象后进程退出。第 12 步目前对结果未知对象采取“保留，等待 garbage-cleaner”的合同，如果第 13 步程序却只扫描 `copyObjects` 记录，M2 仍没有闭合。

可接受的两种处理只有：

1. A 扩展 pending 记录接管所有会产生新对象且可能结果未知的盘事务；或
2. 计划明确写成“第 13 步只闭合跨格式复制，普通写入孤儿仍是上线阻塞依赖/用户接受的已知缺口”，并且最终结论不得写“对象生命周期全部闭合”。

按“第 13 步是最后一步”和总设计稿第 4.4、15.2 的目标，推荐第一种：统一记录所有需要跨重启发现的未决新对象，至少覆盖第 12 步已有的结果未知路径，而不是只登记复制键。若官方 `cleanupOldTransactions` 已能覆盖普通事务，则必须把它与 pending-copies 的边界、证明字段和测试写成明确合同，不能只在“诚实范围”一句里缩窄。

这是本轮唯一仍需在计划文字中补强的点；不要求照搬旧线 C 的 `/gc/epoch`/上传代协议。

### 3. B freeze 覆盖无官方直接痕迹

**可接受，且已由用户明确批准。**

它不是官方原有 SMT 实现，而是利用官方已有的 `IDataPartStorage::freeze`、`ClonePartParams.external_transaction` 和 `Backup()` 事务分支做最小 Cloud 挂接。计划已写明限定 Keeper 盘、回调顺序和不改普通盘。保持这些限定即可，不需要改回 `removeSharedRecursive`。

### 4. C 转换函数和 `allowPreserveEngine` 判据是推断

**可接受，但不能冒充官方恢复。**

`cloud_mode_engine` 0–4 是官方设置文档的直接语义；被剥掉的函数实现、调用点和显式远端判据没有当前开源实现。按用户定的 AST 显式 disk/storage_policy + context 真远端盘，是合理的最小恢复方案。报告和代码注释应继续区分：设置语义是官方，具体函数判据/调用点是【推断】。

### 5. C 三处 Shared 挂接无公开痕迹

**可接受，但要证明是最小必要挂接，不能顺带改公共语义。**

`:904`、`:2739`、`:3710` 的 Shared 识别是为了让官方通用 CREATE/设置/UUID 路径认回 SMT 族；这属于闭源引擎被剥后的必要接续。每处应只扩展 `Replicated`/`Shared` 的等价识别，不要改普通 Replicated 的行为，不要把这三处变成新的引擎转换规则。

### 6. E 工作节点缺块即时加载入口是推断

**可接受，但计划必须把“照官方能力”而非“自造更保守限制”写成验收合同。**

官方 `ReadFromMergeTreeAtWorker` 当前是闭源桩，缺块加载的内部入口看不到；用户已明确选择“缺块即时加载再读”，所以用现有 `SharedMergeTreePartsUpdater::loadPart` 和 FetchGuard 是合理的复用，不是另造并行副本协议。

必须补的边界：

- 工作节点收到的 part 名、分区、part 记录版本/czxid 必须来自计划并带到加载调用；
- 记录被合并、删除范围覆盖、分区换代或目标表代变化时不能加载旧块；
- 同一个 part 的并发请求必须共用一次加载，而不是各自拉取；
- 加载失败只能返回官方可重规划的 `NO_SUCH_DATA_PART`，不能把部分结果当成功；
- `canCreateFrom` 不能自行拒绝官方已经支持的 JOIN、`IN`、采样键、计划式等能力；只因确实无法在该 worker 重现的读特性而退回完整副本，并把每一项列入测试。

### 7. F 备份恢复有 SMT 特有推断

**总体可接受，但 F.2 仍必须按通用 SMT 发布器收口。**

`backupData` 的可见分片强引用、replicated coordination、post task、mutation backup，和 RMT 的公开路径对齐；`restoreDataFromBackup` 的恢复锁/非空检查也有官方依据。SMT 的共享视图检查和 `SharedMergeTreeMutationEntry` 过滤属于闭源结构必须补的推断，不是偏离，只要不改变官方外部语义。

但不能把 `attachRestoredParts` 写成一个只针对恢复的“moveDirectory + Create(parts)”新协议。它必须复用第 2.2 的统一 `commitNewParts`/现有 `commitPart` 发布路径，统一处理：

- 新块号与分区实例；
- blobs.list 和逐文件两种格式；
- 目标目录碰撞；
- metadata/version 文件；
- 记忆 ID、session fence、结果未知；
- pending 对象证明和 garbage-cleaner；
- `restore_broken_parts_as_detached` 的 detached 状态。

若 `commitPart` 不能接收恢复所需的附加请求，应先抽出统一 helper，不要复制一套只有 RESTORE 使用的 multi。`backupData` 还要保留 RMT 中 mutation 备份的协调/过滤语义，不能仅备份 part 文件。

### 8. 官方文件改动清单

**可接受，但表述要更精确。**

用户已经批准 B 改 `DataPartStorageOnDiskFull.{h,cpp}`。C 的 `InterpreterCreateQuery.cpp` Cloud 挂接和 E 的 `ReadFromMergeTreeAtWorker.{h,cpp}` Cloud 实现都是当前公开源码留下的闭源桩/声明位置，目录和挂接点对齐官方。其余放在 SMT 私有文件，符合“官方文件只补 Cloud 挂接，不把私有协议散落到公共层”的原则。

需要防止两种越界：

- 不为 A 把通用 `DiskObjectStorageTransaction` 改成特殊复制逻辑；
- 不为 F 把通用 `Backup.cpp` 改成 SMT 专用清理逻辑。

## 还需补到第三节的偏离/风险

除清单第 2 条外，还应把以下两项列为显式验收条件，而不是隐藏在实现细节里：

1. **A 的结果未知记录必须覆盖第 12 步已有的所有跨重启未决对象，或正式登记为缺口。** 只做 `copyObjects` 会重新留下第 12 步已知的 M2 缺口。
2. **F.2 不能新造恢复专用发布事务。** 必须接入统一提交 helper，否则恢复的结果未知、去重、分区实例和对象回收会与普通写入分叉。

## 最终裁定

- 第 13 步计划：**放行进入实现**；
- B：用户批准的 `DataPartStorageOnDiskFull::freeze` 覆盖成立，走 `external_transaction` 的官方 `Backup()` 分支；
- C：显式 disk/storage_policy 且 context 确认真远端盘的判据可接受；
- E：`make_distributed_plan` 按用户决定即时加载；不得额外自造保守拒绝；
- A：pending-copies 方案可接受，但必须在计划中明确普通 INSERT/MERGE 等未决对象由哪条现有/新增证明路径覆盖；否则不能宣称最后一步完整闭环；
- F：照 RMT 的备份恢复协调可以放行，但 `attachRestoredParts` 必须接统一 SMT 发布器，不能形成恢复专用协议。
