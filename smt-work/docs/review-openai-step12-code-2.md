# 第 12 步代码审查（二，2026-12-18）

审查范围：`f25c4f6a9` 后未提交改动；对照报告 5.1–5.3、5.5 和第 1 轮代码报告。只读审查，未改代码。

## 结论：必须改

第 1 轮 M1–M4 基本已落地，且代码确实覆盖了 tmp 目录、格式登记、物化副本清理、refcount 前后 owner 差、缓存失效和 inline 官方挂接。当前有 2 项必须改：FREEZE 并发语义仍可能依赖危险的幂等硬链接，及 refcount/物化恢复的结果未知边界仍未形成可证明协议。

## 一、M1–M4 复核

1. **M1 格式与临时目录：基本通过。** 事务在最终路径折叠后装配 blobs.list，登记只是新目录提示，保留目录排除，普通/紧凑格式按实际节点并存。Keeper 节点严格单控制子节点，宽表提交前限大小。仍需确保所有重放入口守卫覆盖，尤其 FREEZE 的独立普通 commit。
2. **M2 refcount：通过主体。** `finalizeBlobsLists()` 按事务前后持有对象的 blobs.list 分片数差计算，`kept_objects` 不再跳过减计数；来源逐文件/节点实例核对，指标按分片 owner 数。该做法偏离 `getSerializedMetadata/takePendingOwnRemovals` 的表面流程，但语义可接续官方指标“shared by 2+ blob-list parts”，不是问题。必须保留同分片重复对象的显式拒绝。
3. **M3 物化副本：通过主体。** 跨格式复制新对象，已知失败、普通 commit 未提交、重放前主动清理；结果未知交给第 13 步垃圾清理。第 13 步之前这是明确缺口，报告已如实写出，不能在当前里程碑宣称崩溃孤儿已闭合。
4. **M4 inline：通过。** `IMetadataStorage.h` 默认接口和 `DiskObjectStorageTransaction.cpp` 的 `max` 合并是最小官方挂接，且均在 Cloud 条件内；表登记把设置传到盘层，事件也已接入。该路径比合成末尾再读对象转内联少一次对象读删和结果未知窗口。

## 二、必须改

### M1. FREEZE 目标已存在的“同状态幂等成功”不能只按当前记录/链接值判定

**位置**：`MetadataStorageFromKeeperTransaction::createHardLink()` 及 FREEZE 失败清理路径。

两台副本同时 `FREEZE WITH NAME` 时，Backup 失败清理会删除共享 shadow 目录。为让第二台成功，代码将目标已存在且状态相同视为成功。这解决了测试中的互删，但必须证明以下条件同时满足：目标记录与源记录是同一 blobs.list 逻辑文件/同一 link 或同一 object，目标目录实例和目标 shadow 名称属于同一个本次 FREEZE；不能仅按序列化记录相等就忽略目标，因为另一笔操作可能先创建了同名目标、随后正在删除或其来源对象已被替换。

建议在幂等分支核源节点和目标节点的 Keeper `(czxid, version)`/记录内容，并把整个 shadow 失败清理改成“不删除非本次拥有的目标”。如果官方 Backup 的清理不可在 SMT 共享盘上安全使用，应在私有 FREEZE 挂接层增加目标实例保护；否则该幂等分支仍可能掩盖并发删除并导致 shadow 内容不完整。

### M2. 结果未知和 refcount 冲突的清理/恢复仍依赖第 13 步孤儿清理

**位置**：`MetadataStorageFromKeeperTransaction::finalizeBlobsLists()`、`commitImpl()`、物化对象 `copied_objects` 生命周期。

代码已正确区分 known failure 和 unknown outcome，但 tryCommit 结果未知时复制对象保留，当前第 13 步垃圾清理仍是空壳。若第 12 步启用 blobs.list 后进程在对象复制成功、Keeper multi 结果未知处崩溃，下一次表加载可能看见新对象已上传但没有 blobs.list 记录；在垃圾清理接通前，这些对象没有可证明的回收路径。

这可以作为第 13 步明确前置依赖，但不能把第 12 步的“对象不丢”测试等同于“对象最终可回收”。必须在报告中把第 13 步列为上线阻塞依赖，或本步提供最小孤儿扫描/事务证明恢复；并补 refcount 冲突、丢回包、重放后的对象不重复入死队列测试。

## 三、建议和测试判断

1. 第 5 步全量一次失败后同一二进制单独重跑 57/0，原因是 ONCE 故障注入被后台合并抢先消费的推断成立；但测试本身仍应加固：在设置故障点前暂停/排空无关后台合并，或按官方故障点作用域确保注入只命中目标操作。不能只把一次失败归为“无关时序”就结束。
2. 未覆盖项中必须补：FREEZE 后 `getStorageObjects`、`getHardlinkCount`、PartsRemover 对超宽 blobs.list 分批、跨格式失败、物化对象结果未知后回收、同分片共享对象显式报错、blobs.list 对端拉取；第 13 步垃圾清理必须先接再宣称完整。
3. `wrapWithMemoryMetadata` 不采用的理由成立：它不能承载表层 additional requests，且官方 memory transaction 不支持 createHardLink；当前回放装配器是更合适的私有挂接层。
4. 缓存 `(part directory czxid, blobs.list version)` 不加 cversion/pzxid 的理由成立，前提是分片目录严格只有一个 `blobs.list` 子节点；普通每文件目录不能复用这个简化键。

## 四、官方对齐结论

官方两处共约 11 行的 inline 挂接是最小且合理的官方 Cloud 改动；refcount 按分片 owner 数符合官方指标文字；合成/装配、outdated helper、dead queue 和 metadata cache 均接续官方设施。当前阻塞项是 FREEZE 共享 shadow 的幂等实例保护与第 13 步孤儿回收依赖。结论：**必须改**。