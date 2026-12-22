# F9 M1 最终范围：接受 agy 的五组文件、三态接口

**我接受 `review-agy-f9-m1-final2.md:34-60` 的范围，撤回只改 Atomic/Replicated 四个文件的建议。** 统一用 A 延后激活；数据库层 `IDatabase::StartupStatus {Ready, Pending, Failed}`、`getDatabaseStartupStatus() const`，Ordinary 持一个 `loading_stopped`，Atomic、Replicated 用各自的最终任务，Overlay 委托。**不要用一个 false 把等待和失败混在一起。** 本轮只读核对 `2221a3d9a`，未改源码、未编译、未跑测试。

## 为什么接受扩大范围

1. **空指针有两种真实含义。** `InterpreterCreateQuery.cpp:481-491` 可不创建表加载任务；正常无依赖库不能一直等。相反，`DatabaseOnDisk.cpp:223-226` 先 `stopLoading()` 再 `DatabaseWithOwnTablesBase::shutdown()`；`DatabaseReplicated.cpp:1057-1065`、`DatabaseAtomic.cpp:618-626`、`DatabaseOrdinary.cpp:801-815` 都先在库锁内 swap 走自己的任务，再在锁外释放、逐层调基类。此时可以是 task 已空、表的 need_stop 尚未设置。只看表侧停机标志、`!task` 一律 Ready 或一律 false 都不对。已有公开接口不能区分，接受一个受原 mutex 保护的停止位；不是再维护一份任务进度。
2. **Pending 和 Failed 行为不同。** Pending 是正常启动依赖，100ms 后再调度，不做 Keeper I/O、不累计失败；Failed/Canceled、库已不存在、正在停止不能当 Ready，也不能以每表每秒 10 次无限空转。失败交已有失败日志和退避；已知表停机时直接结束、不再重排。两种都返回 false 虽然可防误放行，却不能同时给出正确调度策略和诊断。
3. **虚接口比 SMT 硬编码数据库类型更小、更稳。** `TablesLoader.cpp:143-161` 使库启动依赖本库表启动；`DatabaseAtomic.cpp:574` 依赖 Ordinary，`DatabaseReplicated.cpp:1008` 又依赖 Atomic，不能看低一层的任务。`DatabaseOverlay.cpp:447-470,498-519` 的启动和等待均委托可写子库；只 dynamic_cast Atomic 会漏掉封装。`DatabaseCatalog.cpp:887-895` 只证明已登记。全局启动标志、全局调度任务数都不证明当前库就绪。

## 文件和边界（约 65 行，不含 SMT 本体、注释和宏）

| 文件与参照位置 | 约增行 | 认可的实现 |
|---|---:|---|
| `src/Databases/IDatabase.h:277` | 8–10 | 三态枚举、默认 Ready 的只读虚函数，对应基类空等待。 |
| `DatabaseOrdinary.h:62,115`、`.cpp:789-815` | 22–25 | 一个受 mutex 保护的停止位、共享判据、override；在 swap 同一临界区置 stopped。 |
| `DatabaseAtomic.h:67`、`.cpp:607-626` | 9–10 | 读取 `startup_atomic_database_task` 与同一个 stopped 位，最先 swap 时就置位，不能等基类。 |
| `DatabaseReplicated.h:138/248`、`.cpp:1046-1065` | 9–10 | 用 `startup_replicated_database_task`，同样先置位。由 IDatabase 虚分派，不必扩大现有 wait 的访问权限。 |
| `DatabaseOverlay.h:99`、`.cpp:498-519` | 9–12 | 跳过只读子库，委托实际负责启动的可写子库；无可用目标则 Failed。不能因为首个目标 Pending/Failed 就换一个 Ready 的库。 |

实现时注意：

- `stopped` 优先于空指针；同锁取 `(task, stopped)`，放锁后用 `LoadTask::goals()`、`LoadJob::status()`（`AsyncLoader.h:49-55,89,268`）判断，Failed/Canceled 优先于 Pending，全部 OK 才 Ready。不要持库锁 wait、主动 schedule 或扫描任务名。**空且未停即 Ready 只在本次约定的后续恢复入口使用**：构造和首次激活不允许替换；正常加载 `loadMetadata.cpp:315-338`、运行期建库 `InterpreterCreateQuery.cpp:484-490` 先构造 startup tasks 后调度。不能把该规则推广为任意时刻的“数据库已完全启动”证明。若允许同一库对象 stop 后再次启动任务，须在对应新一代最终任务安装时正确重置或明确禁止复用；目前核到的 `DatabaseOnDisk::shutdown` 是终止路径。
- **状态查询不是持有生命周期锁。** 先前拿到 Ready 后仍可能停机，进入恢复前复核同一库对象和本表停止标志，激活前再检查；`SharedMergeTreeRestartingThread.cpp:353-362` 的 deactivate、restart_mutex 排空与 M2 副本实例 CAS 仍是最终保护。等待库期间应在 `setZooKeeper()` 之前短路；对 Failed 也保留“下轮先查库”的条件，避免每次失败都先扫 Keeper。不能把首轮普通激活也强制等库，仍须发 `startup_event`。
- 不给每个数据库复制一套状态机，不改原 `waitDatabaseStarted()` 的阻塞行为。此接口为 SMT 当前宿主使用；`PostgreSQL/DatabaseMaterializedPostgreSQL.cpp:179-212` 另有最终任务，若没有 SMT 宿主需求本轮不扩到它，也别宣称已覆盖所有派生库。建议保持 CLOUD 限定并在官方改动台账标【推断】。**五组是我同意的技术范围，不是替用户批准新改官方文件。**

验收：无任务同步路径、正常 Pending→Ready、Failed/Canceled、在派生层刚 swap 完而基类和表尚未 shutdown 时查询、Replicated 上层仍 Pending、Overlay 转发、同库多表小调度池及运行时 ATTACH DATABASE。保持已有 A 方案的恢复目标、CAS、值快照、唯一在线副本不等数据阶段约束。
