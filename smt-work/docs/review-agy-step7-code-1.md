# 第 7 步代码审查（一，`review-agy-step7-code-1.md`，2026-12-17）

审查范围：`/home/ham/work-clickhouse-smt/ClickHouse-official`（分支 `smt-official`，基于 `1cbd60abc` 的当前未提交工作树改动，文件时间戳截止 `02:58`）。  
说明：写代码代理已按 [review-openai-step7-code-1.md](file:///home/ham/work-clickhouse-smt/docs/review-openai-step7-code-1.md) 对 `SharedMergeTreePartitionCommands.cpp` 和 `ReduceBlockingPartsTask.cpp` 做了局部重构（已出现 `commitCommand`/`decideOutcome`/`hardlinkTree`/`releaseIntention`），但当前工作树仍处于**半成品且存在多处严重缺陷**的状态；下文均以当前工作树实际代码为准。

## 结论：**不放行**

当前代码存在多个可稳定复现的 P0 级缺陷：会话检查缺失导致栅栏失效、结果未知路径泄漏活会话临时锁、收尾循环在存在在途锁时无限忙等并制造 Keeper/watch 风暴、小删除范围被误写进 `outdated_parts`、`getTableSharedID()` 恒返回空串、跨表 `REPLACE`/`MOVE` 无表结构校验且写错目标 `metadata_version`、读源分片未过滤未收尾删除范围会复活已删数据、以及分区命令提交后仅做第一段拉取未同步本机活跃分片。

---

## 一、对 OpenAI 审查（`review-openai-step7-code-1.md`）逐条回应

### M1. 结果未知直接退出，未实现栅栏后核实与按原 N 重发
- **立场**：**同意 OpenAI 意见**。
- **当前代码状态（半成品，存在多处致命缺陷）**：代理已新增 `decideOutcome()`、`locksStillOurs()`、`commitCommand()`（`src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:86-247`），但当前实现有 4 处硬伤（详见第二节 L1、L2）：
  1. 无盘事务路径 `keeper->tryMulti(ops, responses)` 漏传 `check_session_valid = true`（`:218`），栅栏根本未生效；
  2. 重发循环复用了硬件错误前已 `finalize` 的旧 `zookeeper`（`:195, 201`）；
  3. `outcome == Unknown` 或 `NotCommitted` 达 `MAX_RESENDS` 时调 `keep_locks()`（`assumeUnlocked()`）直接泄漏活会话上的临时块号锁（`:236-241`）；
  4. `decideOutcome()` 对多表 `versioned` 用“全部未变”而非“任一未变”判未提交，且未利用“栅栏后原锁仍在即证实未提交”的事实（`:140-150`）；所有命令的 multi 里也漏了 `CheckStat(lock, czxid, owner)`。

### M2. 源分片未加载到本机时 MOVE/REPLACE 只写记录不建目标目录
- **立场**：**完全同意 OpenAI 意见**。
- **当前代码状态（已改方向，但引入新缺陷）**：代理已删除 `source.part` 本地依赖，改为 `readSourceParts()` + `hardlinkTree()`（`SharedMergeTreePartitionCommands.cpp:376-426`），方向正确，但引入两处高危问题（详见第二节 L5、L6）：
  1. `readSourceParts()` 未过滤分区内已被尚未收尾的删除范围覆盖的旧记录（`:394-401`），会把已 DROP 的分片复活并搬/拷到目标表或 `detached/`；
  2. `hardlinkTree()` 直接读 `MetadataStorageFromKeeper` 缓存，未先对 `src` 子树刷新缓存（`:412-426`），在多副本（恰恰是 M2 场景）且 `metadata_cache_enabled = 1` 时可能读到过期负缓存或旧目录列表，建出空目录并发布坏分片记录。

### M3. `ReduceBlockingPartsTask` 收尾删意图未走意图实例/来源锁协议
- **立场**：**同意 OpenAI 意见**。
- **当前代码状态（已改，但复用 `releaseIntention()` 带来副作用与提前退出）**：代理改为在 `reduceRange()` 里调 `storage.readIntentionState()` + `storage.releaseIntention(*state)`（`src/Storages/SharedMergeTree/ReduceBlockingPartsTask.cpp:114, 199-210`），但 `releaseIntention()` 本身是“本副本放弃自己意图”的语义（详见第二节 L4），会误把其它副本的意图塞进本副本 `pending_intention_releases`、受 `smt_merge_mutate_intention_freeze_in_destructor` 冻结、触发 `merge_selecting_task`，且在接管冲突时配合 `released_intentions` 直接让 `reduceRange()` 提前返回，导致 `FORGET PARTITION` 误报失败。

### OpenAI 建议项回应
- **`makeDropRange()` 对 `exists` 失败显式报错**：**同意**，当前代码已在 `SharedMergeTreePartitionCommands.cpp:274-275` 改为抛 `ABORTED`。
- **`FREEZE` 复用基类及补测**：**同意**（三家已裁定），但当前 `getTableSharedID()` 恒返空串的 bug（见 L7）必须先修。
- **并发与碰撞测试缺口**：**同意**，需在修完代码缺陷后补齐。
- **手动 `FORGET` 确认无在途意图/锁**：**同意**，当前 `forgetPartition` 已检查 `records.empty()` 和 `locks.empty()`（`:692-699`），但 `reducePartition` 存在死循环和提前退出漏洞（见 L3、L4）。

---

## 二、方面一：代码逻辑漏洞、边界、并发、异常和断线

### 必须改

#### L1. `commitCommand()` 漏传 `check_session_valid = true`，且重发复用已失效旧会话
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:194-226`（核心 `:195, 201, 218`）
- **问题**：
  1. 无盘事务路径（`DROP PARTITION` 非 detach、`TRUNCATE`、`DROP PART`）调用 `keeper->tryMulti(ops, responses)`（`:218`），而 `ZooKeeperWithFaultInjection::tryMulti` 默认 `check_session_valid = false`（`src/Common/ZooKeeper/ZooKeeperWithFaultInjection.h:224`）。真实超时或断线后，旧会话的迟到 multi **不会被新会话 `initSession()` 的栅栏挡住**，完全破坏设计 4.3 / 5.6 的前提：`decideOutcome()` 读到未提交后，旧 multi 仍可能在 Keeper 落地。
  2. `commitCommand()` 整个循环复用传入的旧 `zookeeper`（`:195, 201`）。真实硬件错误时 `ZooKeeper::multiImpl` 会 `finalize` 该会话；即使 `decideOutcome()` 经 `getZooKeeperAfterFence()` 拿到新会话并判 `NotCommitted`、且 `check.locks` 为空（如 `DROP PART`/`DETACH PART`）通过 `locksStillOurs()`，下一轮重发仍向已 `finalize` 的旧会话发送请求，连续失败 10 次后误抛 `UNKNOWN_STATUS_OF_TRANSACTION`。
- **修复**：`:218` 必须传 `/*check_session_valid=*/ true`；重发时须使用栅栏后确认有效的会话（且仅在会话与原锁均有效、或无锁命令切新会话后重发，并重建盘事务避免复用旧状态）。

#### L2. `decideOutcome()` / `commitCommand()` 在结果未知或重发超限时泄漏活会话临时锁，且多节点/空锁/核锁条件不完整
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:134-169, 231-246, 539, 576-601, 795, 862-892, 946-973`
- **问题**：
  1. **活会话永久泄漏临时块号锁**：`:236-241` 在 `outcome == Unknown || attempt + 1 >= MAX_RESENDS` 时无条件调用 `keep_locks()`（即 `assumeUnlocked()`）。
     - 当 `outcome == NotCommitted` 但达到 `MAX_RESENDS` 时，已证明未提交却跳过解锁，活会话将永久占着 `block_numbers/<p>/block-N`；
     - 当 `outcome == Unknown` 时（例如并发另一条分区命令推进了 `alter_partition_version`，而本命令在故障注入或网络抖动下实际未提交且本会话仍存活），`decideOutcome()` 只看 `alter_partition_version` 变了且 `proof_records` 不在就判 `Unknown`，调用 `assumeUnlocked()` 同样永久泄漏锁。锁一旦在活会话上泄漏，该分区后续所有 `DROP`/`TRUNCATE`/`MOVE`/`REPLACE` 均会卡死至 `TIMEOUT_EXCEEDED`，合并被永久挡住。
  2. **未利用“栅栏后原锁仍在 ⇒ 必未提交”**：每个带锁命令的 multi 都原子删除了自己的全部锁。栅栏后如果任一原锁 `(czxid, ephemeralOwner)` 仍在 Keeper 中，即可**确定**原 multi 未提交（即便 `alter_partition_version` 已被别的命令改了），应按未提交处理并安全释放锁，绝不能归为 `Unknown` 并 `assumeUnlocked()`。
  3. **`MOVE PARTITION` 多 `versioned` 判定逻辑反了**：`:140-150` 对 `check.versioned`（`MOVE` 放了源表和目标表两个 `alter_partition_version`）要求“全部未变”才判 `NotCommitted`。但二者在同一 multi 里原子递增，**任一** `versioned` 未变即证明整笔未提交。
  4. **multi 缺少锁实例核对与目标分区实例核对**：`DROP PARTITION`（`:539`）、`TRUNCATE`（`:597`）、`ATTACH`（`:795`）、`REPLACE`（`:867, 887`）、`MOVE`（`:951, 968`）均只做 `makeRemoveRequest(lock_path, -1)`，未同笔带 `makeCheckStatRequest(lock_path, -1, czxid, owner)`（违背设计 5.6 第 5 条“同笔核锁并删锁”）；且 `ATTACH FROM`/空目标 `REPLACE`（`:862-892`）和 `MOVE` 目标表（`:946-973`）在 `ops` 里漏加目标 `block_numbers/<p>` 的 `CheckStat(czxid)`。
  5. **`TRUNCATE` 全空分区（全 `N == 0`）仍发空范围 multi**：`:574-601` 在没有任何 `lock.number > 0` 时仍发 multi 推进 `alter_partition_version` 且 `proof_records` 为空，丢回包时必成 `Unknown`；设计 5.12 要求全 `N == 0` 时直接释放全部锁返回。

#### L3. `ReduceBlockingPartsTask::reduceRange()` 存在无限忙等死循环、Keeper/watch 风暴，且将小范围误写入 `outdated_parts`
- **位置**：`src/Storages/SharedMergeTree/ReduceBlockingPartsTask.cpp:116-241`（核心 `:140-149, 155-180, 190-192, 218-241`）
- **问题**：
  1. **无限忙等 + watch 风暴（P0）**：当 `covered.empty() && has_committed_lock == true`（范围内被覆盖的记录已删完，但尚有 `<= range.max_block` 的提交中锁未消失）时：
     - `:166` `if (covered.empty() && !has_committed_lock)` 为假；
     - `:199` `intention_names` 为空；
     - `:218` `covered` 为空，`has_outdated` 为假；
     - `:232-236` 发送仅含 `Set(parts/<p>)` + `Set(virtual_parts)` 的 multi，返回 `ZOK`；
     - `:238` 设 `progress = true`，**零休眠立即进入下一轮 `for (;;)`**！这会以 100% CPU 狂刷 Keeper 写请求并向所有副本广播 `virtual_parts` watch，且在 `FORGET PARTITION` 同步调用 `reducePartition()` 时直接**永久卡死查询**。
  2. **小删除范围被误塞进 `outdated_parts`（P0）**：`:140-149` 把被当前 `range` 覆盖的其他 `isFakeDropRangePart()`（较小删除范围）直接放入 `covered`！导致：
     - `:166` `covered.empty()` 为假，`:173-180` 原本“大范围连同小范围一起删”的逻辑成为**死代码**；
     - 小删除范围名（如 `p_0_2_999999999_999999999`）落入 `:218-231` 被写进 `outdated_parts`，进入 `OutdatedPartsQuorumThread` → `condemned_parts` → `PartsKillerThread` 清理链。
  3. **`block_numbers/<p>` 不存在时死循环 + 循环无退出检查**：`:159` 若 `tryGetChildren(block_numbers/<p>)` 返回 `ZNONODE`，`block_numbers_stat.czxid` 为 `0`、`has_committed_lock` 为 `false`，`:171` 发 `CheckStat(..., czxid=0)` 必返 `ZNONODE`，`:190` 视为用户错误 `continue` 形成紧循环；且整个 `for (;;)` 循环内既不检查 `storage.shutdown_called` 也不检查 `reduce_blocking_parts_blocker.isCancelled()`（后台任务）或查询取消（`FORGET` 路径）。
  4. **未清理范围内残留的 `deduplication_hashes`**：`ReduceBlockingPartsTask.h:17` 注释与设计 5.6 均声明收尾会清理范围内去重散列，但 `ReduceBlockingPartsTask.cpp` 全文没有任何清理 `deduplication_hashes` 的代码。

#### L4. `ReduceBlockingPartsTask` 直接调用 `storage.releaseIntention()` 语义错配，会污染待重试队列并导致 `FORGET` 误败
- **位置**：`src/Storages/SharedMergeTree/ReduceBlockingPartsTask.cpp:114, 195-210`；`src/Storages/StorageSharedMergeTree.cpp:1513-1584`
- **问题**：
  - `StorageSharedMergeTree::releaseIntention()` 设计用于“本副本放弃自己持有的意图”：失败时会把意图塞入本副本的 `pending_intention_releases`（`:1522`）、成功时会唤醒 `merge_selecting_task.trigger()`（`:1563`）、且会受 `smt_merge_mutate_intention_freeze_in_destructor` 故障点拦截（`:1532`）。
  - 在 `reduceRange()` 里用它删任意副本的被覆盖意图：如果该意图正被另一副本接管（version 变化），`releaseIntention()` 在 `:1575` 直接 `return` 不删；回到 `reduceRange()` 下一轮再次看到同名意图，命中 `if (!released_intentions.insert(name).second) return progress;`（`:203-204`）后**直接放弃退出**。若此时是 `FORGET PARTITION` 同步调用 `reducePartition()`，会直接留下未收尾的范围和意图并抛 `CANNOT_FORGET_PARTITION`。
- **修复**：抽独立的范围收尾删意图 helper（在 multi 中同时 `CheckStat(range_path, range_stat->version, range_stat->czxid)` + `CheckStat(intention_path, version, czxid)` + `Remove(intention_path)` + 按锁后 `(version, czxid)` 解锁来源），冲突时重读当前快照重试，不写 `pending_intention_releases`、不触发 `merge_selecting_task`。

#### L5. `readSourceParts()` 未过滤分区内尚未收尾的删除范围，会复活已删除分片
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:385-408`（被 `DETACH PARTITION` `:520`、`REPLACE`/`ATTACH FROM` `:840`、`MOVE` `:942` 调用）
- **问题**：`:394-401` 只是跳过 `isFakeDropRangePart()` 节点本身，**没有先收集分区内已存在的删除范围并剔除被它们覆盖的旧分片记录**。
  - 只要源分区有未收尾的删除范围（例如 `ReduceBlockingPartsTask` 暂停或尚未跑完），`DETACH PARTITION`、`REPLACE PARTITION FROM`、`ATTACH PARTITION FROM`、`MOVE PARTITION TO TABLE` 都会把**已经被删除的分片**当作有效源分片硬链接并重新发布！
  - 同理，`dropPart()`（`:634-640`）也未检查目标分片是否已被未收尾的删除范围覆盖，可能对已删分片执行 `DETACH PART` 复活数据并多写一条 `OutdatedPartsBatch`。

#### L6. `hardlinkTree()` 未刷新 `MetadataStorageFromKeeper` 子树缓存，多副本硬链接可能读到过期缓存写出空目录或漏判 Packed
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:412-426`（以及调用点 `:529, 646, 773, 880, 961`）
- **问题**：
  - `MetadataStorageFromKeeper::existsFile` / `existsDirectory` / `listDirectory` 全部走本地缓存（`MetadataStorageFromKeeper.cpp:351-384, 408-447`）。
  - `DETACH` / `REPLACE` / `MOVE` 在调用 `hardlinkTree()` 前**完全没有**刷新或失效 `src` 缓存；`ATTACH`（`:758`）也只调了 `invalidateCache(source_dir)`（只清该节点和直接子节点列表，**不清子目录如投影目录 `.proj/` 下的节点缓存**，见 `MetadataStorageFromKeeperCache.cpp:105-112`）。
  - 当源分片从未在本机加载、或同名旧分片曾在本机缓存过（如空分区/FORGET 重建后同块号）时，`listDirectory(src)` 可能命中旧缓存或空列表（`ZNONODE` 时 `readChildren` 返回 `{}` 而非抛错，`:375-376`），导致 `hardlinkTree()` 建出空目录或漏判 `data.packed`，并提交一条指向损坏目录的有效 `PartRecord`。
- **修复**：在 `hardlinkTree()` 开始前先对 `src` 调用 `metadata.updateCache({src.string()}, /*recursive=*/ true, /*enforce_fresh=*/ false, nullptr)`（照 `loadSharedPartObject` `StorageSharedMergeTree.cpp:1219`），并确认 `existsDirectory(src)` 为真且非空。

#### L7. `StorageSharedMergeTree::getTableSharedID()` 恒返回空串，且 `shared_path_on_disk` 存在数据竞争
- **位置**：`src/Storages/StorageSharedMergeTree.cpp:349, 383, 419, 842-848`；`src/Storages/StorageSharedMergeTree.h:232`
- **问题**：
  1. `createTableAndReplicaIfNotExist()`（`:349`）写入 Keeper 的 `path_on_disk` 带尾部斜杠：`"shared_merge_tree/<uuid>/"`。
  2. `getTableSharedID()`（`:847`）执行 `fs::path(shared_path_on_disk).filename().string()`。按 C++17 `std::filesystem::path` 规范，以 `/` 结尾的路径其 `filename()` **永远返回空串 `""`**！因此 `getTableSharedID()` 在所有已初始化表上都返回 `""`。
  3. `shared_path_on_disk` 是未加锁的 `std::string` 成员（长度 ~55 字节，堆分配），`SharedMergeTreeRestartingThread` 每次重连激活都在 `loadReplicaFromKeeper()`（`:419`）写它，而查询线程在 `getTableSharedID()` 和各分区命令中并发读它，构成 C++ 未定义行为（数据竞争）。
- **修复**：写入/保存时或读取时去掉尾部 `/` 再取 `filename()`；`shared_path_on_disk` 用互斥锁保护（或复用 `shared_directory_mutex` / 初始化后不可变赋值）。

#### L8. 所有分区命令缺少 `is_readonly` 检查；跨表 `REPLACE`/`MOVE` 缺少表结构兼容校验、表锁，且写错目标分片 `metadata_version`
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:492, 558, 617, 675, 721, 817-826, 881-886, 916-925, 962-967`
- **问题**：
  1. **缺少只读守卫**：7 个分区命令入口均未检查 `is_readonly`（跨表命令也未检查对端表的 `is_readonly`）或 `shared_path_on_disk.empty()`。`getZooKeeper()` 本身不查 `is_readonly`（`StorageSharedMergeTree.cpp:264-270`），表在 `is_readonly == true`（如激活失败或正在停表）时仍会执行分区命令，且若 `shared_path_on_disk` 为空会把目录建到共享盘根路径。
  2. **缺少表结构校验与表锁**：`replacePartitionFrom()` 和 `movePartitionToTable()` 未调用基类 `checkStructureAndGetMergeTreeData()`（`MergeTreeData.cpp:11312-11369`），也未对源/目标表加 `lockForShare()`（`MergeTreeData::alterPartition` / `movePartitionToTable` 均未锁对端表）。不同列、不同类型、不同排序键/分区键的表之间执行 `REPLACE`/`MOVE` 会直接把不兼容分片硬链接进目标表导致数据损坏或查询崩溃。
  3. **写错目标表 `metadata_version`**：`REPLACE`（`:881-886`）和 `MOVE`（`:962-967`）直接拷贝了 `source_part.record`（带源表的 `metadata_version`），而未改为目标表当前的 `metadata_snapshot->getMetadataVersion()`。源表与目标表 ALTER 次数不同时，目标表副本会按错误的元数据版本加载和转换分片。

#### L9. `MOVE PARTITION` 漏清去重散列；`DROP PART`/`DETACH PART` 删散列不在同笔 multi 且存在 TOCTOU；`clearDeduplicationHashes()` 无分批会触发 `ZBADARGUMENTS`
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:337-374, 634-658, 916-996`
- **问题**：
  1. **`movePartitionToTable()` 完全未调 `clearDeduplicationHashes()`**（`:916-996`）；加上 `ReduceBlockingPartsTask` 也没清散列、`SharedMergeTreeSink::resolveConflicts()`（`SharedMergeTreeSink.cpp:412-422`）也只核旧分区实例 `czxid` 不核删除范围覆盖——导致 `MOVE PARTITION` 后用同一去重令牌向源表重新写入会被静默当成重复丢弃。
  2. **`clearDeduplicationHashes()` 没有批大小上限**（`:351-367`）：把整个分区的所有匹配散列一次性塞进一个 `tryGet` 和一个 `tryMulti`（默认去重窗口 10000 条 ⇒ 20000 个子请求）。大分区下必撞 `ZBADARGUMENTS`，被当作 `isUserError` 紧循环重试 100 次后抛 `ABORTED`。
  3. **`dropPart()` 删散列在提交 multi 之外**（`:649`）：违背设计 5.6/5.12 与 RMT（`StorageReplicatedMergeTree.cpp:10215`）“同笔删去重散列”。若后续 `commitCommand` 冲突/失败，活跃分片的去重散列已被提前删光，引发并发重复写入。
  4. **`dropPart()` 存在 TOCTOU**（`:634-637`）：先 `exists(..., &record_stat)` 再单独 `get(...)`，两次读之间记录变化会导致 stat 与内容不匹配，或节点消失时抛原始 `KeeperException(ZNONODE)` 而非 `NO_SUCH_DATA_PART`。应合并为单次 `tryGet`。

#### L10. `ATTACH` / `REPLACE` / `DETACH` / `FORGET` 多处边界逻辑错误
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:551, 695-716, 738-763, 809-814, 841`
- **问题**：
  1. **`ATTACH PARTITION FROM` 空源误报错**（`:841`）：`if (sources.empty() && !allow_replace_partition_from_empty_source)` 漏了 `replace &&`！导致 `ATTACH PARTITION p FROM empty_src` 报 `BAD_ARGUMENTS`（官方仅对 `REPLACE PARTITION` 拦截，见 `StorageReplicatedMergeTree.cpp:9307`）。此外当 `!range && sources.empty()` 时不应发空 multi 推进 `alter_partition_version`。
  2. **`ATTACH PART` 不存在时静默成功**（`:759-763`）：`command.part == true` 且目标目录不存在时，直接 `break` 返回成功而非抛 `NO_SUCH_DATA_PART`。
  3. **`ATTACH` 重试耗尽或遇 `ZBADARGUMENTS` 静默吞失败**（`:809-814`）：`isUserError(ZBADARGUMENTS)` 为真，遇到超限或持续冲突会重试 1000 次后静默跳出 `for` 循环，**不抛异常、把该分片从结果中悄悄丢掉**！
  4. **`DETACH PARTITION` 遇 `ZNONODE` 不重试**（`:551`）：`:527-528` 在 multi 里核对了每个 `source` 的 stat，若并发合并移走了某个源分片，Keeper 返回 `ZNONODE`；`REPLACE`（`:909`）和 `MOVE`（`:991`）都重试 `ZBADVERSION || ZNONODE`，但 `dropPartition()` `:551` 只重试 `ZBADVERSION`，导致并发合并时 `DETACH PARTITION` 直接报错。
  5. **`FORGET PARTITION` 在 `block_numbers/<p>` 已不存在时抛原始 Keeper 异常**（`:695-705`）：`tryGetChildren(block_numbers/<p>)` 返回 `ZNONODE` 时，未报错继续以 `czxid = 0` 构造 multi，最终抛 `KeeperException` 而非 `CANNOT_FORGET_PARTITION`。

#### L11. `PartsUpdater::makePlan()` 对“新分区实例本地提交 vs 旧快照删除范围”存在误驱逐活跃分片漏洞
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:454-461`
- **问题**：`!covered_by_range` 无条件压倒 `isLocalCommitProtected()`。若本副本的 `virtual_parts` 缓存还停留在旧分区实例（`czxid = 100`，带旧删除范围 `p_0_5_MAX_MAX`），此时另一副本 `FORGET` 了分区、本副本向新分区实例（`czxid = 200`）写入了 `p_0_0_0` 并记入 `local_commits`（`partition_czxid = 200`）；在 `updateVirtualParts()` 看到新实例前，`makePlan()` 会因旧实例的 `p_0_5_MAX_MAX` 覆盖 `p_0_0_0` 而绕过 `local_commits` 保护，**把新分区实例刚提交的活跃分片从本地 `Active` 集合误移出**。
- **修复**：仅当 `entry.state && commit->second.partition_czxid <= entry.state->stat.czxid`（删除范围属于同一或更新分区实例）时，`covered_by_range` 才可压倒 `local_commits` 保护。

#### L12. 所有分区命令提交后只调用 `parts_updater.pullVirtualParts()`，既未让本副本立即可见，还可能在已提交后误抛 `UNFINISHED`
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:548, 605, 665, 804, 906, 987-988`；`src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:186-198`
- **问题**：
  - `pullVirtualParts()` 仅执行第一段（更新内存 `virtual_parts`），既不执行第二段 `catchUpLocally()` 切换本机活跃分片，也不触发 `background_operations_assignee.trigger()`。因此命令返回后，**同副本同会话紧接着 `SELECT` 仍看到旧数据**（被删分区仍在、刚 `ATTACH`/`REPLACE`/`MOVE` 的分片还查不到），违背官方文档与设计 5.7/5.12 的“本副本立即可见”。
  - 而且在热分区持续写入时，`pullVirtualParts()` 重试 10 次失败会抛 `ErrorCodes::UNFINISHED`（`SharedMergeTreePartsUpdater.cpp:195`），此时 Keeper multi **已提交成功**，却向客户端报错。
- **修复**：提交成功后（对跨表三命令按 `shared_merge_tree_sync_parts_on_partition_operations`，对其余命令按设计等待语义）应调用两段同步（如 `parts_updater.updateFromKeeper(/*force=*/ true)`，且妥善处理同步失败/日志而不把已提交误报为未提交）。

---

### 建议

- **S1. `SharedMergeTreeHandleBlockingPartsMicroseconds` 计时位置错误**（`src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:500-506`）：`ProfileEventTimeIncrement` 放在 `storage.switchSharedParts()` 之后，只测了一条 `ProfileEvents::increment()`（恒接近 0 µs）。应移到 `switchSharedParts()` 之前（或包住 `switchSharedParts`）。
- **S2. `getMaxPartsCountAndSizeForPartition()` 仍统计被未收尾删除范围覆盖的分片**（`src/Storages/StorageSharedMergeTree.cpp:1739-1755`）：`DROP PARTITION` 后、收尾完成前若立即写入，可能因旧分片仍被计入而误触发 `TOO_MANY_PARTS`。应照 `makePlan()` 先过滤被 `drop_ranges` 覆盖的记录。
- **S3. `SharedMergeTreeSink::resolveConflicts()` 未忽略被删除范围覆盖的旧散列**（`src/Storages/SharedMergeTree/SharedMergeTreeSink.cpp:412-422`）：按设计 5.3 第 404 行，遇到冲突散列时除 `stat.czxid < partition_stat.czxid` 外，还应检查其指向分片是否被当前删除范围覆盖。
- **S4. `takeOverIntentions()` 与 `MergeCoordinator::filter()` 未跳过被删除范围覆盖的意图/分片**（`src/Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.cpp:534-612`、`src/Storages/SharedMergeTree/MergeCoordinator.cpp:410-444`）：在删除范围未收尾期间会做无用接管/调度，并与 `ReduceBlockingPartsTask` 竞争意图版本。
- **S5. `waitForInRangeLocks()` 遇 `ZNONODE` 直接返回**（`SharedMergeTreePartitionCommands.cpp:319-320`）：分区锁目录消失说明自身分界锁也已失效，应直接抛 `ABORTED` 而不是继续去清散列。
- **S6. `truncate()` 未释放 `table_holder`**（`SharedMergeTreePartitionCommands.cpp:558`）：官方 RMT `StorageReplicatedMergeTree.cpp:7513` 入口即 `table_lock.release()`，避免等待在途锁（默认最长 120s）期间阻塞本副本全部 SELECT。
- **S7. `dropPartNoWaitNoThrow()` 仍留旧未实现提示**（`src/Storages/StorageSharedMergeTree.cpp:1781-1784`）：应接上 `dropPart`（捕获异常记日志）或明确标注用途。
- **S8. `ATTACH PARTITION` 对 `detached/` 未做 `ActiveDataPartSet` 覆盖去重及分片元数据校验**（`SharedMergeTreePartitionCommands.cpp:738-745, 770-797`）：若 `detached/` 下存在相互覆盖的目录（如 `p_0_0_0` 和 `p_0_1_1`）或损坏/不兼容结构的目录，会全部盲目发布导致数据重复或坏分片污染全集群。

---

## 三、方面二：官方 Cloud / RMT 做法对齐核查（是否自造东西）

本节仅以官方开源源码（`SharedMergeTree/` 目录外）、官方文档、测试、设置、事件、故障点及 `docs/official-sources/` 为依据。

### 必须改（偏离官方已有设置 / 接口 / 错误码 / 行为）

#### O1. 未接官方 Cloud 设置 `shared_merge_tree_sync_parts_on_partition_operations`
- **官方依据**：`src/Core/Settings.cpp:8550-8552`（`Automatically synchronize set of data parts after MOVE|REPLACE|ATTACH partition operations in SMT tables. Cloud only`，默认 `true`）；`docs/official-sources/web/04-docs-sharedmergetree.md:150`（该设置为 1 时发起副本立即可见新分片）。
- **现状与偏差**：`SharedMergeTreePartitionCommands.cpp:804, 906, 987-988` 未读该设置，且只调了不切本地活跃分片的 `pullVirtualParts()`（见 L12）。

#### O2. `REPLACE`/`MOVE` 未复用官方 `MergeTreeData::checkStructureAndGetMergeTreeData()`，且自创“按盘名相等”校验
- **官方依据**：`src/Storages/MergeTree/MergeTreeData.cpp:11312-11369`，RMT 在 `StorageReplicatedMergeTree.cpp:9223, 9604` 复用它做表结构兼容校验；官方测试 `04150` 只说明不走 `canReplacePartition()` 卡粒度，不等于跳过结构校验。
- **现状与偏差**：`SharedMergeTreePartitionCommands.cpp:817-826, 916-925` 完全省略结构校验；同时 `:824, 922` 用 `getSharedDisk()->getName() != source->getSharedDisk()->getName()` 限制盘名必须相同（设计 5.12 明确只需同一 Keeper 元数据盘、不要求盘名相同，盘层已有 `getZooKeeperName()`/`getZooKeeperPath()`）。

#### O3. `allow_replace_partition_from_empty_source` 误扩到 `ATTACH PARTITION FROM`
- **官方依据**：`src/Core/Settings.cpp:4717-4723`、`src/Storages/StorageReplicatedMergeTree.cpp:9307-9316`、`src/Storages/StorageMergeTree.cpp:3158-3165`（均限定 `if (replace && src_all_parts.empty() && !allow_replace_partition_from_empty_source)`）。
- **现状与偏差**：`SharedMergeTreePartitionCommands.cpp:841` 漏了 `replace &&`，破坏了官方 `ATTACH PARTITION FROM` 空源静默无操作的语义。

#### O4. `DROP/DETACH/ATTACH PARTITION ALL` 与 `ATTACH PARTITION ALL FROM` 被无条件拒绝
- **官方依据**：`src/Storages/MergeTree/MergeTreeData.cpp:8414-8419`、`src/Storages/StorageReplicatedMergeTree.cpp:7488-7491, 9226-9234`、官方测试 `tests/queries/0_stateless/00753_alter_attach.sql:20, 57, 98-131` 与 `00626_replace_partition_from_table.sql:68`（仅 `REPLACE PARTITION ALL` 和 `MOVE PARTITION ALL` 报 `SUPPORT_IS_DISABLED`）。
- **现状与偏差**：`SharedMergeTreePartitionCommands.cpp:495, 735, 827` 无条件调 `getPartitionIDFromQuery()`，直接拒绝全部 `PARTITION ALL` 语法。

#### O5. `DROP PART`/`DETACH PART` 被占用时的错误码偏离官方
- **官方依据**：`src/Storages/StorageReplicatedMergeTree.cpp:10168, 10178, 10188`（分片正在参与合并/操作时报 `ErrorCodes::PART_IS_TEMPORARILY_LOCKED`）。
- **现状与偏差**：`SharedMergeTreePartitionCommands.cpp:639` 报了 `ErrorCodes::NO_SUCH_DATA_PART`。

### 建议（官方已有事件 / 故障点 / 盘接口未接或可更贴近官方）

- **OS1. 未接官方指标 `SharedMergeTreePartitionOperationRetries`**（`src/Common/ProfileEvents.cpp:1400`：“How many times a partition-level operation (DROP/MOVE/REPLACE/CLONE/TRUNCATE PARTITION) had to retry the Keeper multi-write because of a concurrent change”）：`SharedMergeTreePartitionCommands.cpp` 各命令的冲突重试循环（`:551, 610, 668, 810, 909, 991`）均未递增该官方 ProfileEvent。
- **OS2. 未接官方故障点 `smt_clone_partition_pause_before_commit`、`smt_detach_part_replica_set_change_before_commit`**（`src/Common/FailPoint.cpp:63, 343`）：后续跑官方云测试或并发回归测试时需要挂接。
- **OS3. `attachPartition` 自造 `hardlinkTree` + `removeRecursive(false)` 而非复用 `moveDirectory`**（`SharedMergeTreePartitionCommands.cpp:773-774`）：盘事务接口已支持 `moveDirectory()`（`MetadataStorageFromKeeper.cpp:1017-1037`）。改用硬链接再删源目录会为每个原本无链接的普通文件多造一个 `_blob_manager/links/<uuid>` 节点（multi 子请求数与 Keeper 节点数翻倍），且连带拒绝了 Packed 分片的 `ATTACH`（而 `moveDirectory` 本可直接支持 Packed 分片）。
- **OS4. `waitForInRangeLocks()` 未区分 `LEGACY_LOCK_OTHER` / `LEGACY_LOCK_INSERT`**（官方 `StorageReplicatedMergeTree.cpp:9070-9078`）：虽纯 26.8 集群都是现代锁，但按 RMT 跳过 `LEGACY_LOCK_OTHER`、取消 `LEGACY_LOCK_INSERT` 实现成本极低且与设计 5.6 第 3 条一致。
- **OS5. 已对齐官方的做法确认（无需改动）**：
  - `src/Interpreters/InterpreterSystemQuery.cpp:221, 288-289, 927-932` 三处 `#if CLICKHOUSE_CLOUD` 挂接完全贴合 `ActionLocksManager.cpp:24`、`AccessType.h:381` 与 `InterpreterSystemQuery.cpp:3067-3069`。
  - `FREEZE`/`UNFREEZE` 直接复用基类 `MergeTreeData::freeze*/unfreeze*`（`MergeTreeData.h:1112-1135`、`MergeTreeData.cpp:8821-8848, 11662-11772`），未自造布局或私锁协议。
  - `TRUNCATE` 复用 `EphemeralLocksInAllPartitions`（`EphemeralLockInZooKeeper.cpp:170-251`），`freeDirectoryName` 的 `_tryN` 后缀命名符合 `DataPartStorageOnDiskBase.cpp:159` 与 `MergeTreePartInfo.h:221`。
  - `ReduceBlockingPartsTask` 接入官方设置 `allow_reduce_blocking_parts_task`、`reduce_blocking_parts_sleep_ms`（`MergeTreeSettings.cpp:1226-1231, 1692-1695`）和 `ActionLocks::ReduceBlockingParts`；具体类名、批大小算法与范围节点值格式属于无官方公开源码的合理推断。
