# F9 M1：A 方案最小数据库启动挂点

**结论：接受在官方数据库层补一个只读、非阻塞的小挂点。推荐只改 `DatabaseAtomic`、`DatabaseReplicated` 两类，不改 `IDatabase`、`DatabaseOrdinary`、`TablesLoader`、`DatabaseCatalog` 或 `AsyncLoader`。** 在 SMT 里从目录取所属库，转为 `DatabaseAtomic`，通过新增虚函数查询该库实际等待的最终启动任务。限定在本次支持的 Atomic / Replicated 库路径；不能匹配的数据库类型不靠猜测放行。下面行号按 `2221a3d9a` 工作树。只做源码核查，未改代码、未编译、未跑测试。

## 1. 为什么不能仅用现有公开接口

- `src/Interpreters/DatabaseCatalog.cpp:887-895` 的 `tryGetDatabase` 只返回已登记的库对象，不代表启动完成。`:1138` 的 `getReadyDependentViews` 针对视图依赖，不是当前库的最终任务。
- `src/Databases/DatabaseOrdinary.h:99,115` 和 `DatabaseAtomic.h:82,107` 的任务在 protected 区，`DatabaseReplicated.h:175,321` 的最终任务是 private。`dynamic_cast` 只改变静态访问类型，不会获得权限；不接受伪派生类、强转、friend SMT 或通过任务名字搜索来绕过。`IDatabase.h:273-277` 只有阻塞等待，`waitTableStarted` 也不代表同库其它表完成。
- `TablesLoader.cpp:143-161` 建立每库所有表 startup → 库 startup 的依赖，结果是该次加载的临时任务集合，`TablesLoader.h:60-65` 是创建任务，不是读取现有任务。`loadMetadata.cpp:317-331` 异步时不等待，`Server.cpp:3864-3871,4040` 清本地任务引用后设置全局 started；运行中 `InterpreterCreateQuery.cpp:484-490` 还会再建加载任务。不能用全局 started、`getScheduledJobCount()==0`、固定延时或 `system.asynchronous_loader` 的任务名代替。
- `DatabaseOrdinary.cpp:879-883` 的 `alterTable` 会虚调用 `waitDatabaseStarted`。Atomic 的最终任务依赖 Ordinary（`DatabaseAtomic.cpp:570-576`），Replicated 的最终任务又依赖 Atomic（`DatabaseReplicated.cpp:1006-1012`）。只看 Ordinary，甚至在 Replicated 库只看 Atomic，都可能过早放行。`LoadJob::status()`（`src/Common/AsyncLoader.cpp:92-96`）只是短锁取状态，不等待任务；`AsyncLoader.h:49-55,89,268` 已有 `LoadStatus::OK` 和 `goals()`，不需要新状态机。

## 2. 推荐实现：官方 4 个文件，约 16–22 行有效代码

`src/Storages/StorageSharedMergeTree.cpp:217-218` 要求带 UUID 的 Atomic-like 库，不支持普通 Ordinary。`DatabaseReplicated.h:48` 继承 Atomic。**把接口放在这条继承链的最小公共层**，不把所有数据库都改成知道 SMT。以下行数不含空行、注释及可选的构建宏。

| 文件:位置 | 约行数 | 改法 |
|---|---:|---|
| `src/Databases/DatabaseAtomic.h:67` | 1–2 | 在 public `waitDatabaseStarted()` 旁加 `[[nodiscard]] virtual bool isDatabaseStartupComplete() const;`，只返回是否成功完成，不暴露 task。 |
| `src/Databases/DatabaseAtomic.h:82` | 1 | protected 加共享静态判据 `static bool startupTaskCompleted(const LoadTaskPtr & task);`。 |
| `src/Databases/DatabaseAtomic.cpp:607-617` | 9–12 | 判据检查 `task` 非空、goals 非空且每项 status 为 OK；成员函数用现有库 mutex 复制 `startup_atomic_database_task`，放锁后调判据。 |
| `src/Databases/DatabaseReplicated.h:138` | 1 | public 增 `bool isDatabaseStartupComplete() const override;`。不要把现有 private `waitDatabaseStarted()` 改成 public。 |
| `src/Databases/DatabaseReplicated.cpp:1046-1056` | 5–7 | 与自己的 wait 一样在库 mutex 下复制 `startup_replicated_database_task`，放锁后调用 Atomic 的共享判据。 |

示意（两个 .cpp 已分别在 `:22`、`:54` 引入 `Common/AsyncLoader.h`；若用 `std::ranges::all_of` 显式确认 `<algorithm>`）：

```cpp
bool DatabaseAtomic::startupTaskCompleted(const LoadTaskPtr & task)
{
    return task && !task->goals().empty()
        && std::ranges::all_of(task->goals(), [](const auto & job) { return job->status() == LoadStatus::OK; });
}

bool DatabaseAtomic::isDatabaseStartupComplete() const
{
    LoadTaskPtr task;
    { std::scoped_lock lock(mutex); task = startup_atomic_database_task; }
    return startupTaskCompleted(task);
}
// DatabaseReplicated 同样五行，只换成自己的 startup_replicated_database_task。
```

**空指针策略必须限定范围。** Atomic/Replicated 正常经 `TablesLoader` 启动，最终任务保存在库对象，完成后不清，`stopLoading()` 才 swap 走（`DatabaseAtomic.cpp:603-626`、`DatabaseReplicated.cpp:1041-1065`）。这里不要照 `if (!task) return true`：尚未建任务和停止加载均可能为空。对确实没有异步任务的特殊建库路径（例如 `InterpreterCreateQuery.cpp:481` 的 `load_database_without_tables`），先核实这种库能否作为这张需要恢复的已有 SMT 表的宿主；本次没有证明它必然有 task，**不得无日志永久轮询**。如果实际支持该路径，需要由库层明确区分“无启动依赖”和“正在停止”，不能仅凭空指针判断。失败/取消也不算 OK，已有重启退避并报清楚原因，不要 100ms 无声空转。若项目要区分 pending 与失败，仍可保持只读，在判据中对 FAILED/CANCELED 传播已有 `job->exception()`，或返回现有状态；不新增第二个布尔状态。

**再减一处侵入**：若决定调用方按精确类型分别取 `DatabaseReplicated` 和 `DatabaseAtomic`，则上述声明可去掉 `virtual/override`，改为两个非虚只读成员，调用时用实际类型指针，避免改 vtable；不能把 Replicated 先转成 Atomic 再静态调用。二者择一，推荐按上表虚函数以免将来误取基类任务。

**范围限制**：`PostgreSQL/DatabaseMaterializedPostgreSQL.h:27` 也继承 Atomic 并有自己的最后任务（`.cpp:179-203`），`DatabaseOverlay.cpp:447-470,498-519` 则转发。不能把“能转为 Atomic”理解成所有派生引擎只查 Atomic 就够。SMT 调用方先限定已确认支持的具体 Atomic / Replicated（现有工程常用精确 `typeid_cast` 分别判断，也可用引擎类型白名单再走虚调用），不要允许其它覆盖 wait 的派生类误继承基类结果。若后续实际支持其它宿主，再为其真实最终任务加相同 override。无需为本轮在全部 IDatabase 派生类铺一遍接口。

## 3. SMT 侧接入：约 8–15 行就绪判断，另计已经决定的 A 恢复代码

- `src/Storages/SharedMergeTree/SharedMergeTreeRestartingThread.cpp:215-225`：构造阶段和 `first_time` 不允许替换；后续从 `DatabaseCatalog::instance().tryGetDatabase(storage.getStorageID().database_name)` 取当前库。仅当确需替换 `.sql` 时把该库成功就绪作为必要条件。当前库不存在、停机、任务未完成均不得进入 `applyStructureVersion`；pending 返回让现有任务稍后再跑，释放线程槽。不要让普通已匹配激活也依赖全库完成，否则反而形成库等表、表等库。
- **锁序**：在持有表 ALTER、parts、mutation 状态或 `apply_structure_mutex` 等长锁前取就绪证据；不得持库 mutex 等任务。若本次只在恢复计算中才知道需替换，可先取一个无副作用的 ready 值作为 `allow_structure_replace`，匹配成功路径不依赖该值。真正落盘前复核未停机、仍指向同一数据库对象和表身份；`DatabaseCatalog` 查不到或已替换就退出重试。原 `alterTable` 内的阻塞 wait 保留，不删除官方同步语义。全局 started 不作为唯一判断，也不建议硬等该位，避免启动脚本反向依赖。
- `SharedMergeTreeRestartingThread.cpp:96-135`：保持首轮无论延后与否都发 startup_event；仅等待库完成的情况短期重调，失败走正常退避。恢复目标 T、M2 CAS、M3 值快照、完成 T 后立即放开数据阶段沿上一稿，不新增 Keeper 节点、线程或写入登记。

## 4. 是否算可接受的官方文件修改

**技术审查上接受，属于小型只读挂接；并非已找到官方 CLOUD 遗失函数的证据。** 它读取同一最终任务，不引入新记账、注册表、轮询全局任务名或改 `waitDatabaseStarted()` 的行为。若担心非 CLOUD 虚表变化，在两个头和两个实现中统一用已有项目 `CLICKHOUSE_CLOUD` 守卫并保证宏定义一致；不要只包调用方。按项目“原有文件只补有依据的内容”约束，这仍是【推断】的新接口，**建议先由用户明确批准这四个文件的范围并登记**，不是我代替用户授权。若不允许改这四处，目前未找到只靠 SMT 现有公开 API、同样精确且非阻塞的办法。

验收至少含：默认异步加载、小调度池、同库多表中一个延后一个仍需首轮任务；Replicated 的 Atomic 前置任务已完成而本层未完成；运行时 ATTACH DATABASE；停机和失败；无需替换的普通表启动不被延迟。以上为候选最小实现及边界，不是已编译验证的补丁。
