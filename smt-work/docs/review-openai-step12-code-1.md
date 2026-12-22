# 第 12 步代码审查（一，2026-12-18）

审查范围：`f25c4f6a` 后未提交改动，含 `KeeperBlobsList.{h,cpp}`；对照报告第三、四节及第 1/2 轮计划审查。只读审查，未改代码。

## 结论：必须改

主体方向可行：`blobs.list` 装配在 Keeper 盘层、两种格式共存、refcount 按分片 owner 数、跨格式物化、紧凑 outdated 开关和官方 inline 最小挂接均已落实。当前有 4 项必须改，另有 5 项建议。

## 必须改

### M1. `FREEZE` 仍走逐文件普通 `commit()`，`blobs.list` 只读/硬链接边界没有完整证明

**位置**：`MetadataStorageFromKeeperTransaction::setReadOnly/createHardLink`、报告 E 节；基类 FREEZE `MergeTreeData.cpp:11657–11784`、`DataPartStorageOnDiskBase.cpp:536–589`。

计划选择不走 `external_transaction` 可以理解：公开基类入口不是虚函数，直接复制基类会扩大官方文件改动。但当前实现仍要求 `setReadOnly` 对 blobs.list 内逻辑文件逐个 CAS 改写控制节点、再逐个建立 shadow 硬链接；这会把同一 `blobs.list` 节点反复重写，且 `createHardLink`/FREEZE/UNFREEZE 并发的结果未知、refcount 和 shadow 目录清理边界没有在计划中完整闭合。

必须补出明确状态机：同一 blobs.list 节点的只读标记如何按文件保留、每个 shadow 文件如何核源记录实例、并发重复 FREEZE 如何幂等、任一文件提交成功而后续文件失败如何清理。若不能给出这些证明，应改为在私有 Cloud 挂接点传入官方支持的 `external_transaction`，一次事务冻结一个分片。当前不能仅凭测试通过放行。

### M2. 物化副本对象复制的失败和结果未知仍可能留下不可追踪对象

**位置**：`MetadataStorageFromKeeperTransaction::copyObjects()` 及报告 D.6。

计划规定跨格式复制新对象，明确失败、普通 commit 未提交和重放前清理；tryCommit 结果未知交给垃圾清理。但没有写清复制对象如何登记到现有 `_transactions`/dead queue，使孤儿清理能发现它；如果对象已上传、Keeper multi 未发送或结果未知，`objects_to_remove`/`written_objects` 的归属必须跨事务重试保持一致。

必须保证物化复制出的每个对象都有明确 owner：已知失败立即入死对象队列，普通 commit 的 proof/undo 规则可判定，tryCommit 未知由已有对象回收扫描可发现；不能只靠临时 C++ 容器。补一次跨格式复制后表 multi 丢回包/进程崩溃的恢复测试。

### M3. `blobs.list` 写入守卫对 `tmp_*`、FREEZE、目录改名的格式判定仍是推断，未形成可验证的最终目录映射

**位置**：`MetadataStorageFromKeeperTransaction` 的登记/守卫和报告 A 节。

表登记决定“新目录”格式，实际操作在 tmp 目录回放，最后折叠到目标目录。当前计划依赖“最终路径推断”和容器目录排除；但跨分片事务、DETACH/ATTACH、shadow、投影子目录和 `moveDirectory` 的路径映射必须保证每个文件操作只进入正确装配器，不能在回放中途按路径切换。

必须把“事务最终目标目录 → blobs.list 装配器”的映射作为事务内固定状态，覆盖所有 `moveDirectory`/改名链；来源已有格式不能被登记开关覆盖；未登记的跨格式硬链接必须硬失败。这个边界完成后，两格式并存才可信。

### M4. `MetadataStorageFromMemory` 单记录共享对象约束与“按分片 refcount”需要显式拒绝/处理

**位置**：`MetadataStorageFromMemory.cpp:168–169` 的 `chassert(!found)`，报告 D.5。

按分片计数符合官方指标文字“blobs shared by 2+ blob-list parts”，但如果同一 blobs.list 分片内两个逻辑文件引用同一 object，装配器会触发单记录约束或净变化计算错误。当前计划说遇到就报错，但实现入口、错误类型、重放和源文件清理必须明确。

必须在合成前检查每分片内 object key 唯一；冲突报普通错误而不是 `chassert` 崩溃。删除/覆盖时按实际文件引用与 owner 变化计算，不能按去重 key 只减一次。

## 建议

1. 缓存键只用分片目录 czxid + blobs.list version 的理由成立，因为该目录严格只有一个控制子节点；普通每文件目录仍必须保留完整 cversion/pzxid 失效。
2. `outdated` compact=false 与 compact=true 节点并存的读写方式合理，但运行时切换和大批量 multi 超限要单独测试；第 5 步一次时序失败属于后台清理竞态，不能简单忽略，应加稳定插入/锁定顺序测试。
3. `getHardlinkCount`、FREEZE 后 `getStorageObjects`、PartsRemover 超限、同分片共享对象、跨格式失败和 blobs.list 对端拉取仍未充分覆盖，列为本步必须补的测试债。
4. refcount 指标和 dead 对象 bytes 已接官方语义；继续核 refcount 父节点 child 数与对象计数的更新时点。
5. `inline_file_max_bytes` 的官方两处改动共约 11 行（含注释/条件块）是最小且合理的挂接；代码已标明这是【推断】的“表设置传入盘层”路径，官方没有公开传递方式。相较合成末尾再读回对象转内联，当前方案更安全、更少重复 IO。

## 两方面结论

盘层装配、refcount、outdated 和 inline 接续官方方向正确；但 FREEZE 逐文件 CAS、物化孤儿归属、tmp 到最终目录映射、单分片共享对象约束仍未形成可证明的实现边界。第 5 步一项失败应加固测试，未覆盖的跨格式/崩溃/refcount/PartsRemover/FREEZE/拉取用例应补。结论：**必须改**。