# 第 12 步（blobs.list 与紧凑 outdated 格式）代码审查 — 第 2 轮复审

- **审查对象**：`/home/ham/work-clickhouse-smt/ClickHouse-official` 未提交改动（基于 `f25c4f6a9`）、报告 `docs/2026-12-18-step12-compact-report.md` 第五节（5.1–5.5）、测试 `test/step12-compact/step12_test.sh`
- **结论**：**放行**

---

## 一、第 1 轮必须改项（M1–M6）逐条核销

| 条目 | 核查结果 | 代码证据 |
|---|---|---|
| **M1** `kept_objects` 漏减 `refcount` 导致共享对象泄漏 | **已解决** | `MetadataStorageFromKeeper.cpp:2134-2140`（`finalizeBlobsLists` 移除 `\|\| (change < 0 && kept)`，照常更新 `refcount_changes`）；`1996-1997`（`resolveRefcounts` 仅在 `count <= 0` 且 `kept_objects.contains(blob)` 时跳过入队） |
| **M2** 关停时先注销表登记再 `partialShutdown()` | **已解决** | `StorageSharedMergeTree.cpp:994-999`（`unregisterBlobsListTable()` 移至 `partialShutdown()` 之后） |
| **M3** `KeeperBlobsList::decode()` 越界 `resize` 与路径/目录校验 | **已解决** | `KeeperBlobsList.cpp:27-43, 52-53, 81-83, 98-107`（先核 `total_bytes`/`count` 与剩余长度，拒非空目录项与空/`.`/`..`/`blobs.list` 路径段，`encode`/`decode` 一致）；`KeeperBlobsList.h:38-40` 注释与 `checkObjectsUnique()` 对齐 |
| **M4** `invalidateCache` 漏清 `<path>/blobs.list` 与 `parsed_blobs_lists` | **已解决** | `MetadataStorageFromKeeper.cpp:1184-1222`（`invalidateCache` 与 `invalidateCacheSubtree` 均调用 `invalidateBlobsListsAbove` 清 3 层 `blobs.list` 及解析缓存，`invalidateCacheSubtree` 另按前缀清 `parsed_blobs_lists`） |
| **M5** `tryCommit()` 将发送前准备异常误映射为 `UNKNOWN_OUTCOME` | **已解决** | `MetadataStorageFromKeeper.cpp:2365-2382`（`Coordination::Exception` 仅保留硬件错误码，其余发送前异常一律映射 `ZBADARGUMENTS`，允许上层确定回滚新写对象） |
| **M6** 补齐丢回包/并发借用删来源、对端拉取 `blobs.list` 两项测试 | **已解决** | `test/step12-compact/step12_test.sh:164-205`（第 11 节写与共享变更丢回包、第 12 节 5 轮并发 `REPLACE` vs `DROP`、第 13 节对端拉取断言 `SharedMergeTreeDataPartsFetchFromPeer > 0`）；另补第 14 节同备份名并发 `FREEZE`；`step5_test.sh:207-215` 也已加固 |

另外第 1 轮建议项中，`copyObjects()` 已改用 `global_context->getReadSettings()/getWriteSettings()`（`MetadataStorageFromKeeper.cpp:1294`），官方 2 处内联挂接点已补 `[推断]` 注释（`IMetadataStorage.h:200`、`DiskObjectStorageTransaction.cpp:421`）。

---

## 二、5.3 四处新增改动与 `step4-blobs` 偶发失败判断

### (a) `logCurrentExceptionNoThrow` 改用 `std::current_exception()` + `std::rethrow_exception()`
- **判断：安全，可放行。**
- **依据**：核查 `MetadataStorageFromKeeper.cpp:149-184`，函数先取 `std::current_exception()` 判空，为空时直接打保底日志返回，不再执行可能触发 `std::terminate` 的裸 `throw;`；重抛分派与日志写入均包在 `try { ... } catch (...) {}` 内，满足 `noexcept` 契约，且使宽表超 `max_request_size`（第 8 节）稳定返回错误而非崩溃。
- **小建议（不阻断）**：`MetadataStorageFromKeeper.cpp:146-148` 注释称“未使用异常对象的 `catch (...)` 子句中活动异常可能不存在”，这与 C++ 标准 `[except.handle]` 不符（标准保证 `catch (...)` 块内活动异常一直存在；实际崩溃可能另有 ABI/上下文原因）。建议注释按报告 5.3.1 口径改为客观说明“实测 `tryLogCurrentException` 内部裸 `throw;` 曾触发无活动异常终止，此处改用 `std::current_exception()` 判空防御”，避免留下不准确的语言规则描述。

### (b) `commitImpl` 分三类（创建/修改/删除）+ `dropEntry()`
- **判断：设计成立且边界安全，可放行。**
- **依据**：核查 `MetadataStorageFromKeeper.cpp:626-651, 2300-2318` 与 `MetadataStorageFromKeeperCache.cpp:70-85, 135-167, 235-242`：
  1. 跳过只做 `Check` 未改动的节点（`existed && exists && !changed && !replaced`），彻底消除了 `shared_merge_tree` 根与表目录被误写入 `invalidated_paths` 进而通过 `isHintBlocked` 祖先检查误杀全表提示的根因；
  2. 新建节点（`!existed && exists`，含新表目录与新分片目录）走 `dropEntry()`，清空本节点缓存与父目录列表并递增 `current_generation`，但不加入 `invalidated_paths`；
  3. 安全性上，`putNodeFromHint` 本身拒绝负节点（`MetadataStorageFromKeeperCache.cpp:143`）、校验 `generation` 与 `(czxid, version, mzxid)` 单调性；且若某路径此前已被删除而留在 `invalidated_paths` 中，`dropEntry()` 不会擦除该失效标记，旧提示仍会被拦截。修改和删除/换类型节点仍走 `invalidate`/`invalidateSubtree`。实测第 11 步 `blobs.list` 模式提示命中恢复至 16–20 次、50/0 全过。
- **小建议（不阻断）**：`invalidateAfterCommit`（`MetadataStorageFromKeeper.cpp:635-639`）在 `changed`/`removed` 分支未顺手清理 `parsed_blobs_lists`；由于 `parseBlobsList` 校验了 `(czxid, version)` 不会读到旧数据，仅是内存回收略延后，不构成逻辑漏洞。

### (c) `createHardLink` 目标已存在且状态相同时幂等成功
- **判断：在不修改官方 `MergeTreeData.cpp` / `Backup.cpp` 的约束下，此【推断】取舍可以接受，可放行。**
- **依据**：
  1. 核查官方 `src/Storages/MergeTree/Backup.cpp:194-210`，非 `external_transaction` 路径下任一文件失败都会触发 `CleanupOnFail` 执行 `dst_disk->removeRecursive(destination_path)`。官方 RMT 每副本独享本地盘无此冲突，而 SMT 共享盘上两副本共用同一 `shadow/<name>/<table_dir>/<part>`，若后到的副本在 `createHardLink` 报 `FILE_ALREADY_EXISTS`，其清理回调会直接删掉先到副本正在写的共享 shadow 目录。
  2. 核查实现 `MetadataStorageFromKeeper.cpp:1764-1777, 1800-1808`：仅当 `blobs.list → blobs.list` 目标已有完全相同序列化记录（同对象、同内联、同只读），或普通文件源与目标已指向同一 `link_id` 时才幂等返回；不重写节点、不重复增加 `refcount`（`owners_after - owners_before == 0`）。目标存在但内容/对象不同、跨格式硬链接（`:1780-1781`）以及普通文件源尚未转为链接（`:1817`）仍严格抛 `FILE_ALREADY_EXISTS`。
  3. 报告已明确标为【推断】，且第 12 步第 14 节与第 7 步双模式（111/0）验证了并发同备份名 `FREEZE` 与 `UNFREEZE` 计数归位。
- **需记录的已知残余边界（不阻断）**：
  - 语义上比 `DiskLocal` 的 POSIX `link(2)`（同 inode 也报 `EEXIST`）略宽松，仅限完全同目标记录/同链接；
  - 若两副本在极窄窗口内同时执行 `Create(shadow/same/.../<part>)` 目录本身，后提交方在 `createDirectory` 遇到 `ZNODEEXISTS` 仍不重试（`commit()` 仅重试 `ZBADVERSION` 与 `refcount/*` 的 `ZNODEEXISTS`/`ZNONODE`），理论上仍可能触发 `Backup.cpp:194` 的 `CleanupOnFail`；要 100% 闭环只能将来在官方挂接点传 `external_transaction`，当前作为已知边界记录即可。

### (d) 第 13 节测试修正与 `cfg12` 缓存存活时间 5→120 秒
- **判断：合理且准确。**
- 写入方本地挂载新分片不经过盘读，盘缓存中天然没有该分片元数据；官方设置说明也明确对端拉取是从已有该分片元数据的副本获取。改为 `s2` 先加载入缓存、`s1` 冷重启后从 `s2` 拉取并断言 `SharedMergeTreeDataPartsFetchFromPeer > 0`，`cfg12` 缓存 TTL 从 5s 提至 120s 以覆盖约 30s 的重启窗口，真实覆盖了 `SharedMergeTreeInterserverEndpoints.cpp:681-692` 的新路径。

### `step4-blobs` 全量第 15 节失败 2 项的判断
- **判断：报告的根因推断完全成立，确认与第 12 步无关；建议后续顺手加固 `step4_test.sh`（不阻断本步放行）。**
- **依据**：
  1. 核查 `src/Common/FailPoint.cpp:61`，`smt_commit_merge_change_version_before_op` 为进程全局 `ONCE` 故障点；
  2. 核查 `test/step4-merge/step4_test.sh:139, 155, 217-232`，前序第 10 节（`d.r`）和第 11 节（`d.hp`）均以 `merge_selecting_sleep_ms = 200` 建表且进入第 15 节前未删表/未停合并；
  3. 一旦前序表的后台合并在第 12 轮左右抢先消耗掉 `ONCE`，`d.lk` 该轮合并就会成功生成 `all_0_2_1`，随后第 13–35 轮（共 23 轮）分片数恒为 1 而非 3，精确产生 `23` 次失败；末尾再次 `OPTIMIZE FINAL` 将 `all_0_2_1` 重合为 `all_0_2_2`。两项失败现象与数字完全吻合，且同二进制单独重跑 72/0 全过。
  4. **加固建议**：在 `step4_test.sh` 第 15 节前 `DROP TABLE` 或 `SYSTEM STOP MERGES` 前序后台合并表，消除全量回归偶发抖动。

---

## 三、官方做法接续 vs 自造核查与非阻断建议汇总

- **官方接续情况**：仅改 2 个官方文件（`IMetadataStorage.h`、`DiskObjectStorageTransaction.cpp`，共 11 行，`#if CLICKHOUSE_CLOUD` 包裹且已标 `[推断]`）；全部表设置、事件、指标均接续官方定义，无自造开关或协议；`KeeperBlobsList` 编码、`createHardLink` 同状态幂等及跨格式物化结果未知留第 13 步垃圾清理均已诚实标注【推断】或已知缺口。
- **非阻断小建议（留作记录，不阻断放行）**：
  1. 修正 `MetadataStorageFromKeeper.cpp:146-148` 关于 `catch (...)` 的注释措辞；
  2. `StorageSharedMergeTree::~StorageSharedMergeTree()`（`StorageSharedMergeTree.cpp:258`）里 `unregisterBlobsListTable()` 可顺手挪到 `background_operations_assignee.finish()` 之后，与 `shutdown()` 顺序完全对称；
  3. `step4_test.sh` 第 15 节前停掉或清理前序后台合并表（`d.r`/`d.hp`）；
  4. 第 13 步接上官方垃圾清理后，补测跨格式物化拷贝“结果未知且最终未提交”的孤儿回收（对应报告 5.2 遗留缺口）。
