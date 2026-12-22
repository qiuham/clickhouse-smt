# F9 M1 方案 A 最终统一：接受 openai 窄方案（agy）

- **对照文件**：[review-openai-f9-m1-final2.md](file:///home/ham/work-clickhouse-smt/docs/review-openai-f9-m1-final2.md)、[review-agy-f9-m1-final2.md](file:///home/ham/work-clickhouse-smt/docs/review-agy-f9-m1-final2.md)。
- **结论**：**完全接受 openai 的窄方案**——不改 `IDatabase`、`DatabaseOrdinary`、`DatabaseOverlay`，**只改 `DatabaseAtomic.{h,cpp}` 与 `DatabaseReplicated.{h,cpp}` 共 4 个官方文件（约 20 行）**。同时撤回我上一轮的 `loading_stopped` 字段，经源码核实确实不需要；仅建议返回值直接复用官方已有的 `std::optional<LoadStatus>`（0 新增枚举、0 新增文件），以干净区分 `PENDING`（短重调）与 `FAILED`/`CANCELED`/`stopLoading`（失败退避+告警）。

---

## 一、为什么接受窄方案，以及 `loading_stopped` 为何不再需要

1. **只改 4 个文件已覆盖 SMT 全部持久化宿主**：
   - `StorageSharedMergeTree.cpp:217-218` 强制要求表带 UUID，不支持 `DatabaseOrdinary`。
   - 全仓 `git grep "public DatabaseAtomic"` 仅有 `DatabaseReplicated` 与 `DatabaseMaterializedPostgreSQL`；`DatabaseAtomic` 和 `DatabaseReplicated` 即 SMT 的真实持久化宿主链，把接口收在最小公共基类 `DatabaseAtomic`（并由 `DatabaseReplicated` override），完全无需牵动 `IDatabase`、`DatabaseOrdinary`、`DatabaseOverlay`。
2. **源码核实 `loading_stopped` 不需要**：
   - 核 `src/Interpreters/InterpreterCreateQuery.h:231`（`load_database_without_tables` 默认 `false`）、`InterpreterCreateQuery.cpp:481-491`、`src/Interpreters/loadMetadata.cpp:92` 及 `src/Databases/TablesLoader.cpp:143-163`：
     - **服务启动**（`loadMetadata`）：先统一挂载库，随后由 `TablesLoader::startupTablesAsync()` 在调度任何表启动前为每个库调用 `startupDatabaseAsync()`，填充非空 `startup_*_database_task`；
     - **运行时 `CREATE DATABASE` / `ATTACH DATABASE`**（`InterpreterCreateQuery`）：`load_database_without_tables == false`，同样必走 `TablesLoader::startupTablesAsync()` 填充非空 `startup_*_database_task` 并等到 `OK`；
     - **任务完成后永不清空**，直到 `stopLoading()`（`DatabaseAtomic.cpp:623`、`DatabaseReplicated.cpp:1062`）才 swap 置空。
   - 因此，对 `DatabaseAtomic` / `DatabaseReplicated` 而言，正常活跃库的最终任务**必然非空**；`!task` 只会出现在“尚未建任务”或“已 `stopLoading()` 停机/卸载”，**两者都不应放行**，无需再额外维护 `loading_stopped` 布尔成员。
3. **关于 `bool` vs `std::optional<LoadStatus>` 的微调建议**：
   - openai 自己也指出（`final2:42,52`）：*“仅等待库完成的情况短期重调，失败走正常退避并报清楚原因，不要 100ms 无声空转；若项目要区分 pending 与失败，可返回现有状态”*。
   - 官方 `src/Common/AsyncLoader.h:49-55` 已有 `enum class LoadStatus : uint8_t { PENDING, OK, FAILED, CANCELED }`，且 `DatabaseAtomic.cpp:22`、`DatabaseReplicated.cpp:54` 均已包含 `<Common/AsyncLoader.h>`。
   - 返回 **`std::optional<LoadStatus>`**（仍只改同样的 4 个文件、~22 行，0 新增枚举、0 新增成员）比纯 `bool` 更彻底：`PENDING` 走固定 100ms 短重调且 0 Keeper I/O，`FAILED`/`CANCELED`/`std::nullopt` 走正常指数退避并打清晰告警日志，彻底消除“失败/停机误进 100ms 静默空转”的风险。

---

## 二、统一的最小官方文件清单与判据（4 文件，约 20–22 行）

> 以下 4 处改动均属【推断】的只读小挂接（非官方已有签名），按项目规则建议**先由用户确认批准这 4 个文件范围**并登记台账，统一用 `#if CLICKHOUSE_CLOUD` 守卫（头与实现保持一致，或保持普通只读接口）。

| 官方文件:位置 | 约行数 | 改动内容 |
|---|---:|---|
| `src/Databases/DatabaseAtomic.h:67,82` | 2–3 | `public` 在 `waitDatabaseStarted()` 旁新增 `[[nodiscard]] virtual std::optional<LoadStatus> getDatabaseStartupStatus() const;`；`protected` 新增 `static std::optional<LoadStatus> getStartupTaskStatus(const LoadTaskPtr & task);`（前向声明或复用已有 `AsyncLoader.h` 里的 `LoadStatus`）。 |
| `src/Databases/DatabaseAtomic.cpp:607-617` | 12–14 | 实现 `getStartupTaskStatus(task)` 与 `DatabaseAtomic::getDatabaseStartupStatus()`（在 `mutex` 下拷贝 `startup_atomic_database_task`，**解锁后**调共享判据）。 |
| `src/Databases/DatabaseReplicated.h:138` | 1 | `public` 新增 `std::optional<LoadStatus> getDatabaseStartupStatus() const override;`（不动现有 `private waitDatabaseStarted()`）。 |
| `src/Databases/DatabaseReplicated.cpp:1046-1056` | 5–6 | 在 `mutex` 下拷贝 `startup_replicated_database_task`，**解锁后**调用 `DatabaseAtomic::getStartupTaskStatus(task)`。 |

### 共享只读判据（无锁读 `AsyncLoader`）

```cpp
std::optional<LoadStatus> DatabaseAtomic::getStartupTaskStatus(const LoadTaskPtr & task)
{
    if (!task || task->goals().empty())
        return std::nullopt;
    bool has_pending = false;
    for (const auto & job : task->goals())
    {
        switch (job->status())
        {
            case LoadStatus::OK:
                break;
            case LoadStatus::PENDING:
                has_pending = true;
                break;
            case LoadStatus::FAILED:
                return LoadStatus::FAILED;
            case LoadStatus::CANCELED:
                return LoadStatus::CANCELED;
        }
    }
    return has_pending ? LoadStatus::PENDING : LoadStatus::OK;
}

std::optional<LoadStatus> DatabaseAtomic::getDatabaseStartupStatus() const
{
    LoadTaskPtr task;
    {
        std::scoped_lock lock(mutex);
        task = startup_atomic_database_task;
    }
    return getStartupTaskStatus(task);
}
```
（`DatabaseReplicated::getDatabaseStartupStatus()` 同理 5 行，仅将成员换为 `startup_replicated_database_task`。）

---

## 三、SMT 侧统一接入判据（两家无分歧）

1. **宿主白名单（精确 `typeid_cast`，不误吞其它派生库）**：
   ```cpp
   auto db = DatabaseCatalog::instance().tryGetDatabase(storage.getStorageID().database_name);
   const DatabaseAtomic * atomic_db = nullptr;
   if (db)
   {
       if (const auto * replicated = typeid_cast<const DatabaseReplicated *>(db.get()))
           atomic_db = replicated;
       else if (const auto * atomic = typeid_cast<const DatabaseAtomic *>(db.get()))
           atomic_db = atomic;
   }
   ```
   - `DatabaseReplicated` → 虚调用 `DatabaseReplicated::getDatabaseStartupStatus()`（覆盖其对 Atomic/Ordinary 的完整依赖链）；
   - `DatabaseAtomic` → 虚调用 `DatabaseAtomic::getDatabaseStartupStatus()`（覆盖其对 Ordinary 的依赖链）；
   - `DatabaseMaterializedPostgreSQL`、`DatabaseOverlay` 或库不存在（`!db`）→ `atomic_db == nullptr`，**不按就绪放行**，打明确告警走失败退避。
2. **三态分流（先查状态、不持长锁、空等 0 Keeper I/O）**：
   - 在 `RestartingThread` 持表 `ALTER`/`parts`/`mutation`/`apply_structure_mutex` 等长锁**之前**取就绪状态：
     - `LoadStatus::OK` → 允许该轮 `allow_structure_replace = !first_time` 进入恢复落盘（构造与 `first_time == true` 仍恒为 `false`，且匹配成功路径不依赖库启动完成，避免库等表、表等库）。
     - `LoadStatus::PENDING` → 置 `waiting_for_database_startup = true` 并以固定 `100ms` 重调；后续轮次在 `runImpl()`/`tryStartup()` 顶部先复查上述判据，仍为 `PENDING` 则直接返回（**0 次 Keeper 读、不重连、不计指数退避**），释放线程池槽位。
     - `LoadStatus::FAILED` / `LoadStatus::CANCELED` / `std::nullopt` / `atomic_db == nullptr` → 清 `waiting_for_database_startup`，打清晰日志，按现有失败退避处理（绝不当作 `OK`，也不 100ms 静默空转）。
3. **其余 M1/M2/M3 与验收要求不变**：
   - `setSharedPathOnDisk` 移至恢复成功后，`SharedMergeTreePartitionCommands.cpp:1314-1322` 补 `arePartsLoadedOnce()`；
   - `restoreMetadataVersionAfterRestart` 持 `apply_structure_mutex`、锁内拷贝 `{entry, is_done}` 值快照（M3）、保留 `current_version > version` 禁倒退、仅 `allow_equal_version` 放行 `==`、恢复补写带 M2 CAS（`replica_stat.czxid` + `version_stat` + 无 `is_active`）；
   - 补齐 `async_load_databases=1` + 小调度池同库多表、`DatabaseReplicated`（Atomic 完成但 Replicated 未完）、运行时 `ATTACH DATABASE`、停机/失败、普通已匹配表不被延迟，以及 `L=0`/本地 `v2`/`H=3`、唯一在线 `v_stop`、写盘后 CAS 失败自愈等验收用例。
