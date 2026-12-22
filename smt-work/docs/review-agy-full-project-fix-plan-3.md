# 全项目审查修复计划评审（第 3 轮）

- 评审对象：`/home/ham/work-clickhouse-smt/docs/2026-12-20-full-project-fix-plan.md` 第六节（含第 4 点补充，以及第五节新增 F13）。
- 核实方式：只读对照 `ClickHouse-official`（`smt-official` 分支 `HEAD 66c851b3b`）源码。
- **总体结论：放行（无阻塞项；附 4 条实现时必守约束与 1 处文档笔误同步，无需再走一轮计划审查）。**

---

## 一、核心判断：F9 方案 2 慢路径替代是否闭环？

**结论：完全闭环，且优于引入 `max_truncated_alter_version` 新节点（零新 Keeper 节点、零自造格式）。**

### 闭环证明
1. 任意新分片 `P`（结构版本 `part_v`）提交成功的**唯一**途径，是在同一原子 multi 中通过 `Check(replicas/<本副本>/metadata_version, stat.version)`，且此前已核对该节点在 `stat.version` 时的值 `<= part_v`（若遇 `ZBADVERSION` 且重读值 `> part_v`，则不提交 `P`，撤销对象并按本副本当前结构转换重写后再走同一检查）。
2. 记 `T_P` 为 `P` 写入 `parts/<p>/P` 的原子时刻，`T_adv` 为 `replicas/<本副本>/metadata_version` 首次升至 `> part_v` 的时刻，则必有严格先后 **`T_P < T_adv`**。
3. 在 `SharedMergeTreeMutations::truncate()` 将扫描顺序改为 **① `replicas/*/metadata_version`（时刻 `T_rep`） → ② `parts/`（时刻 `T_parts`） → ③ `outdated_parts/`** 后，对任意 `alter_version > part_v` 的 ALTER 变更条目：
   - 若 `T_rep < T_adv`：`truncate()` 读到 `min_replica_metadata_version <= part_v < alter_version`，**不截断**；
   - 若 `T_adv < T_rep`：则 `T_P < T_adv < T_rep < T_parts`，`truncate()` 扫 `parts/` 时必看到 `P`（或 `P` 已被合并替换 / 落入 `outdated_parts/` / 触发 `parts_changing = true` 放弃本轮），同样**不截断**。
4. 因此：**分片绝对不可能带着比某条已被截断的 ALTER 更旧的版本发布成功**；同时在 M12 窗口（Keeper `{table}/metadata = v2`，本副本停在 `v1`）下，`replicas/<本副本>/metadata_version` 仍为 `v1`，快路径一次通过、零重写、零等待，彻底解决 M12 且保住并发 `INSERT + ALTER`（`step8_test.sh` 第 14/25 节）。

---

## 二、第六节各项与 F13 逐条复核

1. **F12（第六节第 1 点）**：**放行**。`cleanupEmptyPartitions` 遇非空 `parts/patch-*-<p>` / `block_numbers/patch-*-<p>` 本轮跳过、由 `cleanupUnusedPatches` 经 `outdated_parts/` + `locked_by` 安全回收；`forgetPartition` 报 `CANNOT_FORGET_PARTITION` 不裸删并在 multi 补 `Check(parts, parts_root_stat.version)`。完全收口第 2 轮 B1。
2. **F9 方案 2（第六节第 2 点）**：**放行（须落实下方 2 条实现约束）**。快路径 `<=`、慢路径重写不等待、补丁走护栏 a 且 `PartRecord.metadata_version` 填本地版本、窗口 1 含 `getColumnsChangedOnFly()` 与排除 `is_killed`，全部到位。
3. **F13（第五节第 7 点，`01646`）**：**放行**。已核 `src/Interpreters/InterpreterSystemQuery.cpp:1478-1495`，`doRestartReplica` 在 `throw_on_error == false` 时只捕获 `ABORTED` 记 Warning 并返回 `nullptr`，与官方 RMT 分支语义一致。
4. **第六节第 3 点小同步**：F3a 非 leader / `stop()` 清缓存、F3b 统一用桶内最大 `ctime` 均到位；仅有一处括号笔误见下。

---

## 三、实现时必守的 2 条约束 + 1 处笔误同步（代码审查将逐条核对）

1. **约束 1（`convertToCurrentStructure` 必须绕过查询级元数据缓存）**：
   - `src/Storages/SharedMergeTree/SharedMergeTreeSink.cpp:197` 现写的是 `storage.getInMemoryMetadataPtr(context, false)`（`bypass_metadata_cache = false`）。
   - 在默认 `enable_shared_storage_snapshot_in_query = 1` 下（`MergeTreeData.cpp:13046-13066`），`context` 里缓存着 INSERT 启动时的旧版本 `v0`。若不改为 **`bypass_metadata_cache = true`**，慢路径调用 `convertToCurrentStructure` 会拿到旧的 `v0` 原样重写，再次撞上 `replicas/<r>/metadata_version = 1` 的 `ZBADVERSION` 形成死循环直到重试耗尽！
   - 实现 F9 时必须将 `SharedMergeTreeSink.cpp:197` 改为 `storage.getInMemoryMetadataPtr(context, /*bypass_metadata_cache=*/ true)`。
2. **约束 2（`SharedMergeTreeSinkPatch` 走护栏 a 时的 `ZBADVERSION` 慢路径处理）**：
   - `SharedMergeTreeSinkPatch` 没有 `convertToCurrentStructure`；在 `SharedMergeTreeSinkPatch.cpp:184` 将 `Check({table}/metadata, ...)` 替换为 `Check(replicas/<r>/metadata_version, stat.version)` 后，须在 `:420-433` 明确区分该项失败的两种情况：
     - 重读 `replicas/<r>/metadata_version` 值仍 `<= patch_v`（`applyStructureVersion` 写回节点的假冲突）：直接更新 stat 重发原 multi，不删已提交的补丁 S3 对象、不重算；
     - 重读值 `> patch_v`（本副本结构已前进）：撤掉本次补丁对象并按原 `:427` 抛 `ZBADVERSION`（或走 `retryLightweightUpdateOnce` 按 `bypass_metadata_cache = true` 重算，二选一均可，均闭环）。
   - 同时 `SharedMergeTreeLightweightUpdate.cpp:220-226, 273-275` 读取生成补丁用的本地版本时须确保与 `updateLightweightImpl` 实际使用的结构一致（直接取产出补丁分片的 `part->getMetadataVersion()` 或在调用前读本地 `getInMemoryMetadataPtr(..., true)`，并读本副本 `replicas/<r>/metadata_version` 的值与 stat）。
3. **文档笔误同步（`plan.md:78`）**：
   - 第六节第 3 点括号里仍误写成“（先放 `zookeeper_mutex` 再取 `zookeeper_pool_mutex`）”，实际 `detail.md:53, 76-79` 是**先拿 `zookeeper_mutex`，再拿 `zookeeper_pool_mutex`，复制完配置后再放 `zookeeper_mutex`**。编码严格按 `detail.md` 执行即可。

*（附注：在单条极长流式 INSERT 跨越 `DROP COLUMN a` + `ADD COLUMN a` 且其间 `DROP COLUMN a` 变更又恰好被 `truncate()` 清理的极端情况下，`convertToCurrentStructure` 无法识别同名重加列，与现有实现行为一致，且默认 `finished_mutations_to_keep = 100` 下几乎不可达，非阻塞。）*

---

## 四、补充复核：第六节第 4 点（openai 第 2 轮处理）

逐条核对 `plan.md:79-85`，**全部同意并放行**，新增 2 条实现时必守约束（接前两条，合称约束 3–4）：

1. **F1（主会话重建抛异常时仍须清空池槽位，`plan.md:80`）**：**同意**。先取走池槽位（或用 `SCOPE_EXIT` 在锁外 `finalize` 旧池会话），保证主会话重建异常也不遗留旧地址池会话。
2. **F3a（不改官方 `clearOldBlocks`，`plan.md:81`）**：**同意**。照官方 RMT，不比官方保守，登记一致即可。
3. **F9 离线副本窗口（去掉 `if (replica.active)`，看全部副本，`plan.md:84`）**：**同意**。
   - 核实 `OutdatedPartsQuorumThread.cpp:378`：离线副本超过 `cutoff` 后 `readReplicas()` 不再阻塞 `truncate()`；去掉 `SharedMergeTreeMutations.cpp:949` 的 `if (replica.active)` 后，离线副本只要还没被 `SYSTEM DROP REPLICA`，就会通过其 `replicas/<r>/metadata_version` 保住它尚未应用过的 ALTER 记录，彻底堵住首次激活期间写入旧结构分片的截断窗口，语义与 RMT 保持一致。
   - （可选顺手加固：在 `truncate()` 删除 multi 中对 `replicas` 根补 `CheckStat(replicas, cversion)`，堵住新副本并发建表的极窄窗口。）
4. **F12（删除 multi 对 `parts` 根做 `cversion` CheckStat，`plan.md:82`）**：**同意，已核实 `src/Coordination/KeeperStorageImpl.cpp:1222` 原生支持 `CheckStat` 的 `cversion` 校验**，但实现时须守住以下 2 条约束：
   - **约束 3（`parts` 根必须同时校验 `version` 和 `cversion`，不能只校验 `cversion`）**：当 `parts/patch-*-<p>` 目录**已经存在但为空**时，并发 `LightweightUpdate` 往该目录发布新补丁不创建目录（`parts` 根 `cversion` **不变**），但会在同一 multi 执行 `Set(parts)`（`SharedMergeTreeSinkPatch.cpp:228`，`parts` 根 `version` **必变**）；而首次建新补丁目录时 `cversion` 与 `version` 都变。因此在 `cleanupEmptyPartitions` 和 `forgetPartition` 的删除 multi 中，对 `parts` 根用 `CheckStat` **同时校验 `version` 和 `cversion`**（或 `parts` 根 `cversion` + 每个已有空补丁目录 `cversion`），两者兼防、只需 1 个请求。
   - **约束 4（`forgetPartition` 须把 `ZBADVERSION` 纳入重试）**：`SharedMergeTreePartitionCommands.cpp:1161` 目前仅对 `ZNOTEMPTY` 重试；加上 `parts` / `block_numbers` 的 `CheckStat` 后，无关分区的并发提交会推高 `parts` 根 `version`/`cversion` 返回 `ZBADVERSION`，须把 `:1161` 改为 `code == Coordination::Error::ZNOTEMPTY || code == Coordination::Error::ZBADVERSION` 再 `countRetry(); continue;`，避免并发写入时误抛异常。
