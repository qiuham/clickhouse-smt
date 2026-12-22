# 第 7 步代码审查（三，2026-12-17）

审查范围：`ClickHouse-official` 基于 `1cbd60abc` 的未提交改动；对照 `docs/2026-12-17-step7-partition-report.md` 第五节、`docs/review-openai-step7-code-2.md`、`docs/review-agy-step7-code-2.md`。

## 结论：不放行

第 2 轮的 5 项必须改已经基本落实。第 1 步全套、第 2–7 步、fix1 均按报告通过；第 7 步已经 105/105，两个并发 `FREEZE WITH NAME` 也通过。两次第 3 步和第 1 步 review1 的偶发失败已单独重跑通过，按现有证据不归本次改动。

但盘层重放日志还有 1 个确定的完整性问题：`createDirectoryRecursive()` 自己记录一次操作，同时又调用会记录操作的 `createDirectory()`，导致重放日志重复记录和重复执行。修完并重跑至少第 1 步 disk、stateless、session/证明相关测试后再放行。

## 一、盘层 `NoCommitOptions + ZBADVERSION` 重放复核

### 结论

把内部 Keeper 的 `ZBADVERSION` 放在私有 `MetadataStorageFromKeeperTransaction` 层消化，方向正确；没有改官方 `DiskObjectStorageTransaction.cpp`，也符合本项目“只在私有层补 Cloud 行为”的边界。

当前 4 条安全边界也已落到代码：

- `commit()` 只在 `NoCommitOptions` 下进入重试；带 `additional_requests` 的表层提交和 `tryCommit()` 不重试。
- 只有明确返回 `ZBADVERSION` 才重放。`ZNODEEXISTS`、`ZNONODE`、硬件错误和未知结果仍走原有错误或 `_transactions` 证明路径。
- 每次重试都生成新的 proof transaction id；确定未执行的旧轮先 `finishTransaction(false)`，下一轮重新登记。
- 最多 10 轮，每轮 5–50 毫秒随机退避；重放前清空 staged 节点、删除对象列表、引用计数增量、Keeper 会话和新对象标记。

操作参数按值保存，`createMetadataFile()` 使用已经上传的对象键，没有重新生成对象键。这些处理与 `_transactions` 不冲突：`ZBADVERSION` 是 Keeper 明确拒绝，multi 没有执行，旧 proof 不会迟到提交；后续硬件错误只等待新一轮 proof。

### 必须改

#### M1. `createDirectoryRecursive()` 在操作日志中重复记录内部操作

**位置**：`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp:913-924`，以及 `recordOperation()` 调用点。

当前代码的顺序是：

1. `createDirectoryRecursive(path)` 先记录一个“递归创建”的操作；
2. 函数内部逐级调用 `createDirectory(current)`；
3. 每个内部 `createDirectory()` 又记录一条操作。

例如第一次执行 `createDirectoryRecursive("a/b")`，日志中会有：

- `createDirectoryRecursive("a/b")`
- `createDirectory("a")`
- `createDirectory("a/b")`

发生 `ZBADVERSION` 后，重放会先执行递归创建，再执行两条内部创建。当前 `createDirectory()` 对已经存在的目录会返回，所以现有测试不一定失败；但这不是原始操作序列的重放，且在目录被并发改成文件、被并发删除、或递归创建部分失败后重放时，会改变原操作的错误点和状态。日志还会随嵌套调用重复增长，破坏“每个外部磁盘操作一条日志”的明确模型。

修复方式二选一，但必须保持一种语义：

- 在 `createDirectoryRecursive()` 设置一个不记录内部操作的重放/批量标志，只记录递归操作本身；或
- 不记录递归操作，只让它逐级调用 `createDirectory()`，由每一级目录操作按顺序记录。

推荐第二种：`createDirectoryRecursive()` 是接口上的一个操作，日志只保留它本身；执行内部 `createDirectory()` 时暂时抑制 `recordOperation()`。同时补一个“首次提交返回 `ZBADVERSION` 后重放递归创建”的测试，至少覆盖两级目录。

### 已核实没有发现确定性漏洞的部分

1. `createMetadataFile()` 记录的是按值复制的 `StoredObjects`。对象已经由外层对象存储事务上传，重放只重新读取 Keeper 元数据，不重新生成对象键。
2. `removeRecursive()` 的 `ShouldRemoveObjectsPredicate` 按值捕获，函数对象生命周期覆盖重放；清空并重建 `objects_to_remove` 和 `refcount_changes` 的顺序正确。
3. `createHardLink()` 第一次建立链接时重新生成 link id，但同一轮 staged 状态内源文件和目标文件使用同一个新 id；Keeper multi 的 CAS 会核对当前源记录，重复链接不会混用旧 link id。
4. `incrementBlobRefCount()`、`decrementBlobRefCount()` 只记录净变化，重放后再次执行 `resolveRefcounts()`，不会把上一轮已折叠的增量重复叠加。
5. `submitBlobForRemoval()` 被重放后重新进入删除列表；`buildRequests()` 再次按当前列表生成 enqueue 请求，不沿用上一轮请求或响应。
6. `setLastModified()` 的输入时间没有保留，但 Keeper 盘实现本来使用 Keeper 自己的提交时间；该方法的既有语义不是把调用方时间写进节点，因此不是本轮问题。
7. `tryCommit()` 没有进入盘层自动重试，保持了 `DiskObjectStorageTransaction::tryCommit()` 对硬件结果和对象回滚的决策权，正确。

## 二、第二轮 5 项复核

### M2：`ATTACH PARTITION ALL` 特殊目录过滤——已修复

已改用官方 `DetachedPartInfo::parseDetachedPartName()`，并过滤 `valid_name`、空前缀和 `_tryN`。`broken_*`、`ignored_*`、`deleting_*`、`attaching_*` 不再被当作普通分片。该项通过。

### M3：重发会话和锁释放——已修复

重发轮次改用 `getZooKeeperAfterFence()`，不再固定使用可能已 finalize 的当前会话。未知结果或重试耗尽时先调用 `assumeUnlocked()`，再通过 `releaseBlockNumberLock(path, czxid, owner)` 条件释放，并由待释放队列兜底。不会按路径删除 FORGET 后重建的同名锁。该项通过。

仍需保持一个边界：盘事务带 `additional_requests` 时，表层不能把它交给盘层的普通重放；当前代码没有这样做，符合要求。

### M4：收尾删范围读序——已修复

当前先读 `block_numbers/<p>`，确认没有 `<= max_block` 的在途锁并保存分区实例 czxid，再读 `parts/<p>`，发现新增范围内记录或意图就留到下一轮。最终 multi 同时核对 block numbers 实例和范围实例。该项通过。

### M5：源表和 `DROP ALL` 只读守卫——已修复

`dropPartition()` 现在先调用 `assertWritable()`，再枚举全部分区；源表共享目录为空时，`REPLACE/ATTACH FROM` 会提前拒绝。该项通过。

## 三、第一轮延后项和本轮处理项

- **S3**：继续接受延后到第 8 步。分区命令和范围收尾已清理相关散列；写入冲突路径仍应在第 8 步统一处理删除范围覆盖的旧散列。
- **S4**：继续接受延后。范围收尾按意图实例做 CAS，正确性不依赖调度器提前跳过这些意图。
- **S8**：特殊目录过滤已完成；`ActiveDataPartSet` 覆盖去重和 detached 分片完整元数据校验仍可作为后续增强，但应保留在待办中。
- **OS4**：继续不改。当前 26.8 SMT 只产生现代 `CommittingBlock` 锁，没有混合旧版锁的官方依据。
- **`smt_detach_part_replica_set_change_before_commit`**：继续不接。开源树只有声明，没有调用点、测试或可确定的语义；不自造故障点行为。
- **S1**：`reduceRange()` 的 `exists(all_paths)` 未按批次拆分仍是性能问题。它不改变正确性，但大分区可能超过 Keeper 请求大小，列后续性能工作合理。本轮无需因该项阻挡放行。
- **M1 先 `ZBADVERSION` 再硬件错误的确定性测试**：不要求自造故障点。现有 session/proof 测试间接覆盖证明生命周期；代码上的新 transaction id 和旧轮 `finishTransaction(false)` 已核对。后续若官方增加明确故障点，再补精确回归。

## 四、官方 Cloud / RMT 对齐结论

本轮实现的主要方向可以接续官方做法：

1. 官方本地盘通过 `metadata_mutex` 串行化元数据操作；共享 Keeper 盘在私有层对内部 `ZBADVERSION` 做有限重放，是对等的并发语义，不修改官方基类。
2. `ATTACH PARTITION ALL` 现在复用官方 `DetachedPartInfo` 解析和过滤，不再自造目录命名规则。
3. `FREEZE/UNFREEZE` 仍复用基类；并发冲突由私有盘层消化，而不是修改 FREEZE 协议。
4. 分区命令的锁释放复用现有 `releaseBlockNumberLock()`，按 `czxid + ephemeralOwner` 保护实例，贴合 Keeper 临时锁语义。
5. `REPLACE/MOVE` 的结构检查、目标 metadata version、同步设置、重试事件和克隆故障点均已接上官方痕迹。

唯一需要先修的确定性问题是操作日志的递归重复记录。报告结论：**不放行**。
