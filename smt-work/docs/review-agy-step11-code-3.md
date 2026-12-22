# 第 11 步（第 3 轮）代码复审意见

- **审查范围**：仅核对第 2 轮外审后的增量改动（基于 `cc66fff73` 未提交改动）；对照 `docs/2026-12-18-step11-leader-report.md` 第六节“第 2 轮代码外审处理”、`docs/review-agy-step11-code-2.md`（M1–M2 + S1–S4）及 `docs/review-openai-step11-code-2.md`（M1–M2）。
- **测试状态**：第 2 轮修改后的最终二进制，第 2–11 步 + fix1 全过（step11 50/50），无失败、无崩溃。
- **结论**：**放行**

---

## 一、逻辑漏洞、边界、并发核销

1. **agy M1 + openai M2（池会话入口不变量与 fence 切换）— 已修且通过**：
   - `StorageSharedMergeTree::getZooKeeperAfterFence()`（`src/Storages/StorageSharedMergeTree.cpp:308-334`）不再提前覆写 `current_zookeeper` 和 `pooled_zookeeper_generation`，仅比较代并在变化时调用 `restarting_thread.noteSessionLost()`，把新池会话只返回给当前调用方做 fence 读。
   - `StorageSharedMergeTree::getZooKeeper()`（`src/Storages/StorageSharedMergeTree.cpp:336-366`）加入统一入口代检查：池代变化时立即调 `restarting_thread.noteSessionLost()`（`SharedMergeTreeRestartingThread.cpp:61-68`，原子置 `session_lost`、立即 `setReadonly(false)` 并调度重启），且仍返回旧的已失效/已 fence 会话，禁止在 `partialShutdown -> setZooKeeper -> dropCache -> activateReplica -> updateFromKeeper(true)` 完成前交出新会话。
   - `SharedMergeTreeRestartingThread::runImpl()`（`SharedMergeTreeRestartingThread.cpp:137-166`）改为用原始 `tryGetZooKeeper()` 检查过期，在 `forced` 分支无条件走 `partialShutdown()` -> `setZooKeeper()`；且 `setReadonly(false)` 经 CAS 保护，与 `shutdown(true)` 并发无重复计指标或重启泄漏风险。
2. **agy M2（提示缓存失效前缀算法）— 已修且通过**：
   - `MetadataStorageFromKeeperCache::isHintBlocked()`（`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeperCache.cpp:70-87`）改为先查路径本身，再沿 `/` 逐级截祖先前缀 `contains` 查至 `"/"`（`O(depth * log N)`），彻底消除子路径或 `'-'`/`'.'` 兄弟路径字典序遮蔽祖先失效标记的漏洞，空路径/`"/"`/单层路径边界均安全。
3. **openai M1（Follower 回复前后核对 leader `is_active` generation）— 已修且通过**：
   - `SharedMergeTreePartsUpdateLeader::verifyActiveGeneration()`（`src/Storages/SharedMergeTree/SharedMergeTreePartsUpdateLeader.cpp:352-360`）统一核对 `replicas/<r>/is_active` 的 `czxid == replica_generation`。
   - `SharedMergeTreePartsUpdater::updateVirtualParts()`（`src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:295-317`）在 `ask()` 前（`:297`）与收到回复后（`:316`）均核对 `verifyActiveGeneration`，并与回复的 `leader_generation`、`replica_generation` 及选举节点 `verifyGeneration` 一并校验，不符则计 `PeerNotFound` 回退 Keeper 直读。
4. **第 2 轮建议项 S1–S4 — 已全部落地**：
   - `verifySelfActive()`（`SharedMergeTreePartsUpdateLeader.cpp:362-390`）合并为单次批量 `zookeeper->tryGet(Strings{path, active_path})`；
   - `collectCandidates()`（`SharedMergeTreePartsUpdateLeader.cpp:258-265`）先按 `active_generations` 过滤再去重，避免重启瞬间新节点被旧节点遮蔽；
   - `MetadataStorageFromKeeperCache::deserialize()`（`MetadataStorageFromKeeperCache.cpp:353-354`）v2 跳过循环补齐 `names_count > MAX_NODES` 上限；
   - 清理了 `PartsUpdater` 冗余 `fallback` 与重复注释，并更新了 `SharedMergeTreeInterserverEndpoints.h:259-265` 的线程局部覆盖说明。
5. **非阻塞观察（备忘）**：池模式开启时每次 `getZooKeeper()` 会经 `Context::getPooledZooKeeper()` 取池锁核代（纯内存锁、无 Keeper RPC），正确性完全成立；后续若压测热路径出现锁竞争，再考虑按槽位原子读 generation 优化即可。

---

## 二、官方做法接续 vs 自造核查

- 官方文件改动无新增，仍仅 `src/Interpreters/Context.h`（+9 行）与 `src/Interpreters/Context.cpp`（+72 行）。
- 整表绑定单个池会话的恢复状态机现已与非池表及官方 `shared_merge_tree_use_zookeeper_connection_pool` / `max_zookeeper_pooled_connections` 语义对齐；盘层提示缓存与对端拉取线程局部覆盖均未侵入官方盘/分片源码，自造节点格式与端点协议已标注【推断】且边界收敛。

**结论：放行。**
