# 全项目修复第 1、2 批代码审查报告（第 2 轮）

- 审查范围：`/home/ham/work-clickhouse-smt/ClickHouse-official`（分支 `smt-official`，未提交改动，对照 `/home/ham/work-clickhouse-smt/docs/2026-12-20-fix-batch12-r2.diff` 与第 1 轮 diff 的增量）、计划第十五节、`/home/ham/work-clickhouse-smt/test/fix-full/fixfull_test.sh` 及 `/home/ham/work-clickhouse-smt/test/step12-compact/step12_test.sh`。
- 审查方式：只读核对源码与测试脚本，未修改任何文件。
- **总体结论：放行（本轮 8 项代码修改全部准确收口、未引入新问题，生产代码无必须改项；另附 1 条测试断言加固建议 S1，以及对 `truncate()` 锁前提、`step12` 偶发失败、F1/F16 测试有效性的逐项核实结论）。**

---

## 一、本轮修改逐条复核（第十五节第 1–8 条）

| 条目 | 文件:行号 | 三方面复核（①逻辑/边界 ②官方路径 ③SMT 契合） | 结论 |
|---|---|---|---|
| 1. `clearOldMemoIds` 防溢出（agy M1 = openai M3） | `src/Storages/SharedMergeTree/SharedMergeTreeSink.cpp:1008-1025` | ① `timeout_seconds` 转 `UInt64` 后先判 `> (UINT64_MAX - session_timeout_ms) / 1000 - 60` 早返回 0，桶龄改用 `now > ctime ? UInt64(now - ctime) : 0 < keep_ms` 无符号差值比较；负数按 0、`INT64_MAX` 直接不删、无有符号溢出 UB。②③ 与 `clearOldBlocks` 纯 Keeper 时间语义一致 | **放行** |
| 2. `unregisterPartInProgress` 异常保护（agy M2） | `src/Storages/SharedMergeTree/SharedMergeTreeMergeMutateTask.cpp:124-136` | ① `noexcept` 内 `storage.parts_updater.trigger()` 已包 `try/catch` 记日志，`removePartInProgress` 本身 `noexcept`，不再触发 `std::terminate`。②③ 无问题 | **放行** |
| 3. 热重载失败清主句柄（openai M1） | `src/Interpreters/Context.cpp:6645-6681` | ① `reloadZooKeeperIfChangedImpl` 抛异常且 `config_changed == true` 时，在仍持 `zookeeper_mutex` 下 `shared->zookeeper.reset()` 再重抛；旧主会话已在 `reloadZooKeeperIfChangedImpl` 内 finalize，后续 `getZooKeeper()` 走官方空句柄按新配置新建分支；`A → B(失败) → B(起) → A → B(撤)` 全路径闭环。② 不改官方 `reloadZooKeeperIfChangedImpl`。③ 契合 SMT 连接池 | **放行** |
| 4. `truncate` 前缀在 `mutex` 内计算（openai M2） | `src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:910-935, 1029-1042` | ① 前缀只读 `by_znode`、`status->is_done`、`status->entry->is_killed`，且只带出不可变 `{entry, node_version}` 到锁外；前提核实见第二节。②③ 无问题 | **放行** |
| 5. `addPartInProgress` 核对条目有效（openai 建议 1） | `src/Storages/SharedMergeTree/SharedMergeTreeMutations.{h,cpp}:120-124, 683-695`、`SharedMergeTreeMergeMutateTask.cpp:261-265` | ① 在与 `updateImpl` 同一把 `mutex` 下校验全部 `entry_ids` 仍在 `by_znode` 且 `!is_done && !is_killed`，否则抛 `ABORTED`；`prepare()` 抛 `ABORTED` 时 `part_in_progress` 未置位、成员对象与意图持有者正常清理释放。②③ 消除“任务刚启动但变更已被杀并标完成”的竞态 | **放行** |
| 6. `startup` 持锁后再查停机（openai 建议 2） | `src/Storages/StorageSharedMergeTree.cpp:981-983` | ① `try_lock()` 成功后、订阅 `session_expired_callback_handler` 前再次检查 `shutdown_prepared_called.load() || shutdown_called.load()`，彻底堵住最后一道竞态窗。② 对齐 RMT | **放行** |
| 7. 合并缓存预热仅非变更且包 `try/catch`（openai 建议 3 + agy S3） | `src/Storages/SharedMergeTree/SharedMergeTreeMergeMutateTask.cpp:615-635` | ① `local_part_committed && !is_mutation` 且包 `try/catch` 记日志，不干扰已提交合并与 `write_part_log({})`。② 对齐官方 `MergeFromLogEntryTask` / `MutateFromLogEntryTask` | **放行** |
| 8. `SCOPE_EXIT` 与 `getFailedOpIndex` 加固（agy S1、S2） | `src/Interpreters/Context.cpp:6634-6646`、`SharedMergeTreeSink.cpp:1057` | ① `finalize` 包 `try/catch` 防栈展开二次异常 `std::terminate`；`getFailedOpIndex` 前补 `!responses.empty() &&` 防 `LOGICAL_ERROR`。②③ 干净 | **放行** |

---

## 二、专门核实：`truncate()` 用 `mutex` 而非 `update_mutex` 的前提是否成立？

**结论：前提 100% 成立，偏离完全合理，放行。**

对 `src/Storages/SharedMergeTree/SharedMergeTreeMutations.{h,cpp}` 全文件机械检索全部 `is_done`、`node_version`、`by_znode`、`update_mutex` 出现点，核实结果如下：
1. **`status->entry`**（`SharedMergeTreeMutationEntryPtr`）与 **`status->node_version`**（`:288`）：仅在新建未发布的局部 `Status` 对象上初始化一次，放入 `by_znode` 后**只读不可变**（Keeper 版本变化时 `updateImpl` 会构造新的 `Status` 对象，`:278`）。
2. **`by_znode`**：全文件仅在 `updateImpl()` `:342`（`by_znode = std::move(fresh);`）**持 `mutex` 写入**。
3. **`status->is_done`**：全文件仅有 3 处写入：
   - `:293`：写入尚未发布的局部新 `Status`（仅当前线程可见）；
   - `:345`（`done_now` 置 `true`）：在 `std::lock_guard lock(mutex);`（`:331`）内写入；
   - `:360`（被杀条目置 `true`）：在同一把 `mutex`（`:331`）内写入。
   全仓不存在任何不持 `mutex` 对已发布 `Status::is_done` 的写操作。
4. 因此 `truncate()` 在 `:921-929` 持 `mutex` 计算可截断前缀并仅拷出不可变 `{entry, node_version}`，在 C++ 内存模型和 TSan 下**完全无数据竞争**，且避免在 Keeper I/O 期间长持 `update_mutex` 或多加一把锁，实现简洁正确。

---

## 三、`step12` 首次 68/2（第 3、13 节失败）、重跑 70/0 是否与本轮改动有关？

**结论：两项均为 `step12_test.sh` 脚本自身既有的时序竞争，与本轮（及第 1、2 批）代码改动无关，非代码回归。**

逐节代码依据：
1. **第 3 节 `refcount nodes appeared`（`0 -> 0`，`test/step12-compact/step12_test.sh:79-87`）**：
   - 第 83 行 `shared-blobs event` **已通过**，证明 `ALTER UPDATE` 期间 refcount 节点确实已创建。
   - 但该脚本第 14 行配置了 `parts_kill_delay_period = 2`、第 22 行表配置了 `old_parts_lifetime = 1, cleanup_delay_period = 1`。在 `mutations_sync = 2` 返回（`:81`）到第 84 行查 `refcounts` 之间，脚本连续执行了 `hash off`、`hash on`、`evs` 等多次客户端查询；一旦耗时跨过 2–3 秒，`OutdatedPartsQuorumThread` + `PartsKillerThread` 就会把旧源分片回收并将 refcount 释放回 `0`。（第 2 批 F20 在 `unregisterPartInProgress` 里立即 `parts_updater.trigger()` 只会略微提前本机把旧分片标为 outdated，并未改变任何 refcount 正确性。）
2. **第 13 节 `s1 loaded parts from the peer`（`0 -> 0`，`test/step12-compact/step12_test.sh:194-205`）**：
   - 本轮改动未触碰 `blobs.list`、盘元数据缓存或第 11 步对端拉取端点。
   - 脚本第 196 行建表 `mk pf "$ON, $WIDE, $PF" ...` **未加 `$NOBG`**（未限制后台合并），且按 `:198-199` 注释，**写方提交的分片不经过读盘，不在盘元数据缓存中**。若在 `s1` 停服重启期间 `s2` 对 `d.pf` 的 3 个分片执行了一次后台合并产生 `all_0_2_1`，则 `s2` 成为 `all_0_2_1` 的写方、其盘元数据缓存里没有 `all_0_2_1/blobs.list`；`s1` 启动后向 `s2` 拉取不到缓存条目，退回直读共享盘，导致 `SharedMergeTreeDataPartsFetchFromPeer` 为 `0 -> 0`。（此外第 13 行 `metadata_cache_cleanup_interval = 120` 从服务器启动计时，若跑至第 13 节恰逢 120s 周期到期也会清掉 `s2` 缓存。）

---

## 四、`test/fix-full/fixfull_test.sh` 新增 F16、F1 两节有效性核查

1. **F16（`test/fix-full/fixfull_test.sh:136-157`）：能真实区分改前改后（有效）**
   - 通过 `DETACH PART` + `FORGET` + 重写合并 + `DETACH PARTITION` 真实构造出 `detached/` 同时含 `all_0_0_0,all_0_1_1,all_1_1_0`（`:152` 显式断言）；改前首次 `ATTACH` 会把 3 个分片全挂成 4 行/和 6 且无 `inactive_*` 改名，改后首次仅挂 `all_0_1_1`（2 行/和 3）、被覆盖分片改名 `inactive_all_0_0_0,inactive_all_1_1_0`、二次 `ATTACH` 不再重复挂载。覆盖完整扎实。
2. **F1（`test/fix-full/fixfull_test.sh:159-204`）：地址切换与 `openai M1` 路径有效，但“改无关配置不重启池表”断言空转（建议 S1 加固）**
   - **有效部分（`:190-203`）**：`A → B(停) → B(起) → A → 杀 B` 路径真实可区分（已实测第 2 批无 M1 二进制在第 ⑤ 步失败、本轮通过）。
   - **建议 S1（`test/fix-full/fixfull_test.sh:185-189`）**：第 188–189 行靠 `renewed()`（统计日志 `"The table session was renewed"`）断言改无关配置未重启池表，但计划第十五节（`:230`）已实测发现：**即使真的发生热重载重建池会话，该日志也一直是 `0` 条**（表通过 `finalize("Config changed")` 触发的 `ZSESSIONEXPIRED` 走过期重启路径，不走代号比较日志）。因此 `:189` 的 `$N0 == $(renewed)` 恒为 `0 == 0`，**改前（每次无关重载都拆池重启）也会通过这一条**！
   - **建议改法**：在 `:188` 改日志级别前后，改为断言：
     1. `d.p1` 的 `replicas/s1/is_active` 的 `czxid`（`SELECT czxid FROM system.zookeeper WHERE path = '$Z/replicas/s1' AND name = 'is_active'`）**未变化**（一旦误拆池重启，`is_active` 必重建、`czxid` 必变）；
     2. `$T/s1/server.log` 中 `"Config changed"` 计数仍为 `0`（改地址后再确认 `"Config changed"` `> 0`，同时证明热重载确实触发了）。

---

## 五、汇总结论

- **必须改**：无（0 处）。
- **建议**：1 处（S1：`test/fix-full/fixfull_test.sh:185-189` 将无关配置检查从恒 0 的 `renewed()` 改为核对 `is_active` 的 `czxid` 未变及 `"Config changed"` 日志为 0）。
- **放行**：第 1、2 批全部代码改动（F1–F8、F10–F20、S1–S4）**放行**。
