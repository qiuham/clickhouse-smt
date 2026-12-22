# 全项目修复计划 F1、F3、F11 的详细改法（2026-12-20）

- 写于 2026-12-19（北京时间）。
- 对象：`2026-12-20-full-project-fix-plan.md` 里被 openai 判阻塞的 F1、F3、F11（`review-openai-full-project-fix-plan-1.md` 第 1、3、11 节）。
- 仓库 `ClickHouse-official`，分支 `smt-official`，HEAD `66c851b3b`。行号都按这个版本。
- 做法：只读代码，写改法。没改代码，没编译，没跑测试。
- 标“推断”的是没有官方原文或没有核实的判断。

---

## F1 热重载 Keeper 配置时，连接池按新配置重建

### 结论

在 `reloadZooKeeperIfChanged` 里，配置变了就把池里每个槽位的旧会话取出来、清空槽位、关掉旧会话。新会话不在这里建，由下一次 `getPooledZooKeeper` 按新配置建。槽位的 `generation`（代号）只在建新会话时加 1，不再有“置为 1”。

先更正两处前提：

1. 池的代码不在 `#if CLICKHOUSE_CLOUD` 块里。Context.cpp 里这个宏只包着 `ABORTED` 的声明（:497-499）。池是普通代码：结构在 :533-540，取会话在 `getPooledZooKeeper`（:6274-6319）。
2. 计划里写“对每个非空槽位调 `configChanged`”，这样做是错的。槽位的 `sessions_path` 带后缀 `/pool_<槽号>`（:6303），而 `configChanged` 从配置新解析的参数没有这个后缀（`ZooKeeper.cpp:381-400`）。结果是每次热重载都判“变了”。改别的配置项（例如日志级别）也会把全部池会话断掉，所有池表都重启一次。

### 现在的代码

- `getPooledZooKeeper`（:6274-6319）：先在 `zookeeper_mutex` 下复制配置，放锁，再拿 `zookeeper_pool_mutex`。槽位空时按复制的配置建会话，`generation = 1`（:6305）。槽位过期时调 `startNewSession()`，`++generation`（:6309-6315）。
- `startNewSession()` 复制旧参数（`ZooKeeper.cpp:1538-1543`），所以过期重建仍连旧地址。
- `reloadZooKeeperIfChanged`（:6626-6645）只换主会话。
- 表侧（`StorageSharedMergeTree.cpp:308-403`）：`setZooKeeper()` 记下当时的 `pooled_zookeeper_generation`。`getZooKeeper()` 和 `getZooKeeperAfterFence()` 每次都调 `getPooledZooKeeper`，用 `!=` 比代号。不等就 `noteSessionLost()`：表马上只读，重启线程排队。
- 重启线程 `runImpl()`（`SharedMergeTreeRestartingThread.cpp:137-200`）：看表手里的会话是否 `expired()`，或者 `session_lost` 是否被置上。是就 `partialShutdown()` → `setZooKeeper()` → 重新激活。

### 改法

**第 1 处：`Context::reloadZooKeeperIfChanged`（:6626-6645）。**

```cpp
void Context::reloadZooKeeperIfChanged(const ConfigurationPtr & config) const
{
    bool server_started = isServerCompletelyStarted();
    auto component_guard = Coordination::setCurrentComponent("Context::reloadZooKeeperIfChanged");
    std::vector<zkutil::ZooKeeperPtr> old_pooled_zookeepers;
    {
        std::lock_guard lock(shared->zookeeper_mutex);
        shared->zookeeper_config = config;
        const String config_name = zkutil::getZooKeeperConfigName(*config);
        /// The pooled slots are built from the same <zookeeper> section as the main session; only sessions_path differs
        /// (a per-slot suffix), so a slot's own configChanged() is always true. The main session's official comparison
        /// decides for the pool too.
        const bool pool_config_changed = !shared->zookeeper || shared->zookeeper->configChanged(*config, config_name);

        reloadZooKeeperIfChangedImpl(config, ZooKeeperConnectionLog::default_zookeeper_name, config_name, shared->zookeeper, ...);  // 原样

        if (pool_config_changed)
        {
            std::lock_guard pool_lock(shared->zookeeper_pool_mutex);
            for (auto & slot : shared->zookeeper_pool)
                if (slot.zookeeper)
                    old_pooled_zookeepers.push_back(std::move(slot.zookeeper));   /// generation kept
        }
    }
    /// As the shutdown of the pool (:1276-1285): finalize outside the locks.
    for (auto & zk : old_pooled_zookeepers)
        zk->finalize("Config changed");
}
```

说明：

- 官方函数 `reloadZooKeeperIfChangedImpl`（:6587-6624）不改。只在它前面多调一次官方的 `configChanged` 来判断。
- 主会话为空时（`!shared->zookeeper`）也按“变了”处理，和官方 `reloadZooKeeperIfChangedImpl` 对空会话的处理一样。这种情况很少：池表在主会话还没建时就建了池会话。代价是这些池表多重启一次。
- 关旧会话照本文件关机时清池的写法（:1276-1285）：先在锁内取出，放锁后再 `finalize`。

**第 2 处：`Context::getPooledZooKeeper`（:6274-6319），两行。**

1. 复制配置时不先放 `zookeeper_mutex`，而是拿到 `zookeeper_pool_mutex` 之后才放：

   ```cpp
   std::unique_lock zookeeper_lock(shared->zookeeper_mutex);
   ConfigurationPtr zookeeper_config_copy = shared->zookeeper_config;
   std::lock_guard pool_lock(shared->zookeeper_pool_mutex);
   zookeeper_lock.unlock();
   ```

   加锁顺序是“先 `zookeeper_mutex`，后 `zookeeper_pool_mutex`”，和第 1 处一样，不会死锁。这样能挡住一个空档：取会话的线程拿到旧配置后放了锁，热重载在这时清了空槽位，取会话的线程再按旧配置把槽位建出来。改后，热重载要么在取配置之前完成，要么等这个槽位建完再把它清掉。

2. 空槽位建会话时 `slot.generation = 1;` 改成 `++slot.generation;`。第一次建时代号从 0 变成 1，和现在一样。

### openai 提的 4 个问题

**① 槽位怎么重建：清空槽位，下次取时重建。不在热重载里当场建。**

理由：

- 官方设置说明写的是“lazily initialized ZooKeeper sessions”（`ServerSettings.cpp:1553-1556`，按需建的会话）。现在的 `getPooledZooKeeper` 也是空槽位才建。清空后重建，用的是同一条已有路径。
- 当场建（照 `reloadZooKeeperIfChangedImpl` 的写法）有 2 个代价：
  1. 要在锁里连 N 个会话，连新集群慢时，所有池表取会话都被卡住。
  2. 建失败时，槽位里留着一个已关的旧会话。下次取时它 `expired()`，走 `startNewSession()`，又按旧地址建。这正是 F1 要修的问题。

**② 正在用旧会话的线程怎么办：旧对象仍有效，但所有请求都失败；表从 3 条已有路径发现会话换了。**

- `finalize` 之后，旧会话的 `shared_ptr` 仍然有效，不会悬空。旧会话的请求队列已经关闭（`ZooKeeperImpl.cpp:1517-1527`），在途请求和新请求都报会话过期类错误。
- 表发现会话换了，靠下面 3 条路径，都是已有代码：
  1. `finalize` 发 `ZSESSIONEXPIRED` 通知（`ZooKeeperImpl.cpp:1525`）。表在 `startup()` 订阅了这个通知（`StorageSharedMergeTree.cpp:955-958`），重启线程马上排队。`runImpl()` 看到手里的会话 `expired()`，走 `partialShutdown()` → `setZooKeeper()`。
  2. 表的任何调用走到 `getZooKeeper()` 时，`getPooledZooKeeper` 建出新会话，代号加 1，和表记下的代号不等。表调 `noteSessionLost()`，马上只读，并把旧会话还给调用方，让这次请求失败（:394-399）。
  3. 结果未知后的核对读走 `getZooKeeperAfterFence()`，同样比代号（:353-363）。新会话建时做了 `initSession()`（`ZooKeeper.cpp:1511`），会推进本槽位的会话节点版本，旧会话发出的带会话检查的 multi 不会再成功。
- 例子：表 t 绑在 2 号槽位，代号 3。10:00:00 热重载把 Keeper 从地址 A 改成 B。2 号槽位被清空，旧会话被关。10:00:00 重启线程收到通知，看到会话过期，开始重启。`setZooKeeper()` 取到按 B 新建的会话，代号 4。表重新激活后恢复读写。

**③ 代号怎么保证单调递增：只有一处写代号，就是建出新会话的那一刻，而且只做 `++`。**

- 写代号的地方只剩 `getPooledZooKeeper` 的两个分支：空槽位建会话、过期会话重建。两处都在 `zookeeper_pool_mutex` 下做 `++`。
- 热重载只清空槽位，不碰代号。槽位数组在进程运行期间只增不减（`max_zookeeper_pooled_connections` 不能热改，核实记录 M1），只在关机时清掉。所以每个槽位的代号在进程内严格递增。
- 表侧用 `!=` 比较（:359、:389），只要代号变了就能发现。原来“置为 1”的问题是：表记的代号正好是 1 时，重建后还是 1，表发现不了。改成 `++` 后不会再出现。
- 热重载那次和下一次取会话不会各加一次：热重载根本不加。

**④ 新会话建失败时的状态：槽位保持空，代号不变，下次取时再试。**

- `zkutil::ZooKeeper::create` 抛异常时，`slot.zookeeper` 还是空，`slot.generation` 没动。没有“半建好”的状态，也没有提前公布新代号。
- 表这边：重启线程的 `setZooKeeper()` 抛 `Coordination::Exception`，`runImpl()` 记“Failed to establish a new ZK connection”，返回 false（:189-193）。`run()` 按 100～10000 毫秒退避重试（:96-123）。表一直只读，直到新地址能连上。别的异常走 `run()` 的 `catch (...)`，同样退避重试。
- 例子：运维把地址误写成 127.0.0.1:9999。热重载后池表全部只读，INSERT 报只读错误。运维改回正确地址，下一次热重载后，下一轮重试建会话成功，表恢复。

### 不在 F1 里做的

`SYSTEM RECONNECT ZOOKEEPER` 不断池会话，按计划第三节登记，不改。官方这条命令也不断辅助 Keeper 的会话（核实记录 M1）。

### 改动文件:函数

- `src/Interpreters/Context.cpp:Context::reloadZooKeeperIfChanged`（加约 12 行）
- `src/Interpreters/Context.cpp:Context::getPooledZooKeeper`（改锁的写法；`generation = 1` 改 `++generation`）
- `src/Interpreters/Context.h:PooledZooKeeper` 注释：补一句“配置热重载也会换会话，代号加 1”。

### 测试怎么构造

放进 step11 测试（`test/step11-leader/step11_test.sh`，已经配了 `max_zookeeper_pooled_connections = 4`）。

1. **地址切换后恢复。**
   1. 在 Keeper 前面起一个 TCP 转发进程：127.0.0.1:19181 转到 Keeper 的 9181。用 socat，或 20 行的 python 转发脚本（本机有没有 socat 没核实）。记下转发进程的 PID。
   2. s1 的 `<zookeeper>` 写 19181。建池表 `d.rl`（`shared_merge_tree_use_zookeeper_connection_pool = 1`），插 1 行。
   3. 把 s1 配置改成直连 9181，等热重载（默认 2 秒检查一次配置）。日志里应看到池会话 “Config changed” 和表 “restarting the replica”。
   4. 按 PID 杀掉转发进程（不用 pkill）。
   5. 在 60 秒内对 `d.rl` 插 1 行，期望成功，s2 上 `count()` 为 2。修之前这一步一直报只读。
2. **改无关配置不重启池表。** 改 s1 的日志级别，等热重载。期望：`system.metrics` 的 `ReadonlyReplica` 一直是 0，日志里没有池会话被关。这一条挡住 `sessions_path` 后缀导致的误判。
3. **新地址连不上，改回后恢复。** 把地址改成 127.0.0.1:9999。期望池表只读，INSERT 报错。再改回 9181，期望 60 秒内 INSERT 成功。
4. 原 step11 第 10、11 节（池会话恢复、5 张表共用 4 个槽位）照跑，确认代号改法没破坏原有行为。

---

## F3 拆成两项

两项分开写、分开测、在后台任务里各自一个 `try/catch`。一项失败只记日志，不挡另一项。两项共用执行者和频率，见 F3a 的“由谁执行”。

## F3a `deduplication_hashes` 按窗口淘汰

### 结论

可以直接调官方的 `ReplicatedMergeTreeCleanupThread::clearOldBlocks`，不用改它，也不用适配。调用写法和 RMT 一样。由 `OutdatedPartsQuorumThread` 在本副本是分片更新 leader 时执行，周期用官方的 `cleanup_delay_period`。

### `clearOldBlocks` 的前提，逐条对我们的布局

函数声明：`ReplicatedMergeTreeCleanupThread.h:34-41`，`public static`。实现：`ReplicatedMergeTreeCleanupThread.cpp:367-476`、`479-547`。

| 前提 | 官方怎么用 | 我们的布局 | 是否满足 |
|---|---|---|---|
| 目录位置 | `zookeeper_path + "/" + blocks_dir_name`，目录不存在就抛 `NOT_FOUND_NODE`（:490-491） | `<表>/deduplication_hashes`，建表 multi 里就建（`StorageSharedMergeTree.cpp:550-552`） | 满足 |
| 目录下直接是散列节点 | 目录的直接子节点就是散列；有子节点的旧节点用递归删（:413-420） | 平铺，路径由官方 `DeduplicationHash::getPath` 给出：`deduplication_hashes/<分区>_<散列高位>_<散列低位>`（`InsertDeduplication.cpp:69-90`）。值是分片名，没有子节点 | 满足 |
| 节点名格式 | 不解析节点名，只当键 | 同上 | 满足 |
| 时间 | 用每个节点的 `ctime`；“现在”取最新节点的 `ctime`（:382-386），都是 Keeper 时间，不读本机时钟 | 散列节点在提交 multi 里一次建好，不再修改（`SharedMergeTreeSink.cpp:803-805`） | 满足 |
| 删的方式 | 带节点版本删；Keeper 支持 `TRY_REMOVE` 时批量 `TryRemove`，每批 `MULTI_BATCH_SIZE` = 100 个，别人先删了也不报错（:404-437） | 我们另外两处删散列都是带版本条件删（`SharedMergeTreeSink.cpp:494-513`、`ReduceBlockingPartsTask`），与它不冲突 | 满足 |
| 窗口参数 | `replicated_deduplication_window_seconds` 和 `replicated_deduplication_window`，两个条件取先到的（:388-396） | 我们写入只走统一散列（`InsertDeduplication.cpp:503-513`），同步、异步插入都写这个目录。RMT 对这个目录也传这两个设置（`ReplicatedMergeTreeCleanupThread.cpp:66-70`） | 满足 |
| 缓存 | 调用方持有一个 `NodeCTimeAndVersionCache`；函数自己剔除已不存在的键（:493-505） | 放在执行它的线程对象里，只有这个线程用 | 满足 |

所以不需要适配。`AsyncBlockIDsCache`（`deduplication_hashes_cache`）只读这个目录的子节点，节点被删后下一次刷新自然变少，内存不再无界增长。

### 由谁执行、多久一次

- **执行的线程：`OutdatedPartsQuorumThread`**，不新开线程。理由：
  1. 它就是 SMT 里对应 RMT 清理线程的那个任务：周期用 `cleanup_delay_period` + `cleanup_delay_period_random_add`（`OutdatedPartsQuorumThread.cpp:175-183`），`SYSTEM STOP CLEANUP` 停的也是它（`StorageSharedMergeTree.cpp:2017-2018`）。RMT 的 `clearOldBlocks` 也在清理线程里，也受 `STOP CLEANUP` 控制。
  2. 它已经在做表级的 Keeper 清理：截断已完成的变更、清没用的补丁（`OutdatedPartsQuorumThread.cpp:376-396`）。
  3. 分片更新 leader 自己的任务（`SharedMergeTreePartsUpdateLeader::run`）是管选举的，周期用的是 leader 的设置，不适合放清理。
- **谁来做：本副本是分片更新 leader 时才做**，判断用已有的 `storage.parts_update_leader.isLeader()`。
  - 官方 RMT 是 `if (storage.is_leader)`，注释写明这是“宽松条件，两个副本同时清理也没问题”（`ReplicatedMergeTreeCleanupThread.cpp:61-63`）。RMT 默认每个副本都能当 leader，所以 RMT 本来就会多个副本同时清。
  - 我们的分片更新 leader 最多 6 个（每个可用区最多 2 个，`MergeTreeSettings.cpp:1568-1572`）。比 RMT 的人数少。`clearOldBlocks` 本身就是为多人同时清设计的（`TryRemove`、带版本删），所以安全。
- **频率**：跟着这个线程走，默认 30 + 随机 0～10 秒一轮。和 RMT 一样。

### 改法

在 `OutdatedPartsQuorumThread::runImpl()` 里，截断变更那段（:376-396）后面，加一个独立的块：

```cpp
if (storage.parts_update_leader.isLeader())
{
    try
    {
        ReplicatedMergeTreeCleanupThread::clearOldBlocks(storage.zookeeper_path, "deduplication_hashes", *zookeeper,
            (*settings)[MergeTreeSetting::replicated_deduplication_window_seconds],
            (*settings)[MergeTreeSetting::replicated_deduplication_window],
            cached_stats_for_deduplication_hashes,
            log);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Failed to remove old deduplication hashes");
    }
}
```

- 放在 `if (replicas)` 外面。那个条件管的是“有不活跃副本时不截断变更”，和散列无关。
- 放在 `shared_merge_tree_enable_outdated_parts_check` 的提前返回（:399-400）之前，关掉 outdated 检查也照样清散列。
- `OutdatedPartsQuorumThread.h` 加成员 `ReplicatedMergeTreeCleanupThread::NodeCTimeAndVersionCache cached_stats_for_deduplication_hashes;`，include `ReplicatedMergeTreeCleanupThread.h`。
- `.cpp` 补 `extern const MergeTreeSettingsUInt64 replicated_deduplication_window; replicated_deduplication_window_seconds;`。

### 改动文件:函数

- `src/Storages/SharedMergeTree/OutdatedPartsQuorumThread.cpp:OutdatedPartsQuorumThread::runImpl`
- `src/Storages/SharedMergeTree/OutdatedPartsQuorumThread.h`：加一个缓存成员
- 官方 `ReplicatedMergeTreeCleanupThread.*` 不改。

### 测试怎么构造

放进 step2 或 step7 的测试脚本。表设置 `cleanup_delay_period = 1, cleanup_delay_period_random_add = 0`。

1. **时间窗口。** 表设 `replicated_deduplication_window_seconds = 10`。
   1. 插 `(1, 'a')`，再插一次同样的一行。期望 `count() = 1`（窗口内去重）。
   2. 等 12 秒，插一行不同的 `(2, 'b')`。这一步必须有：官方把最新节点的 `ctime` 当“现在”，没有新节点时间就不前进。
   3. 等 3 秒，再插 `(1, 'a')`。期望 `count() = 3`（窗口外可以再写）。修之前是 2，而且 INSERT 返回成功。
2. **条数窗口。** 表设 `replicated_deduplication_window = 3`，秒数用默认值。插 5 行不同的数据，等 3 秒。期望 `system.zookeeper` 里 `deduplication_hashes` 下只剩 3 个节点。重插第 1 行成功；重插第 5 行被去重。
3. **停清理。** `SYSTEM STOP CLEANUP d.t` 后重复第 1 条，期望第 3 步被去重（`count() = 2`）。`SYSTEM START CLEANUP` 后恢复。
4. 6 个副本的表上跑第 1 条，确认多个 leader 同时清理时没有报错日志。

---

## F3b `memo_ids` 清理

### 结论

照设计稿 5.3 节的 5 步实现，写成 `SharedMergeTreeSink` 里的一个静态函数 `clearOldMemoIds`。和 F3a 同一个执行者：`OutdatedPartsQuorumThread`，本副本是分片更新 leader 时执行。时间全用 Keeper 的 `ctime`。正确性靠“先带版本关桶，再删子节点”，不靠只有一个清理者。

### 现在的代码（写入方）

- 选桶 `choose_memo_bucket`（`SharedMergeTreeSink.cpp:642-658`）：桶名 = 本机时间按 60 秒取整（`MEMO_BUCKET_SECONDS` = 60，:83）。`createIfNotExists(memo_ids/<桶>, "open")`，再读值和 stat。**值不是 `"open"` 就不用这个桶**，报“clock skew?”交给重试（:648-653）。所以“新写入不选已关闭的桶”现在已经做到了，不用改。
- 发布 multi（:808-812）：`CheckStat(桶, 选桶时的 version, czxid)`，再 `create 桶/<记忆 ID>`。
- 桶检查失败（:887-893）：判定没提交，清掉桶，换当前开放的桶重发。
- 结果未知时的核对 `resolve_unknown_outcome`（:586-618）：先读记忆节点 M，再读桶 B。M 在 → 已提交。M 不在，且 B 的值是 `"open"`、czxid 和 version 都没变 → 没提交。其它情况 → 报 `UNKNOWN_STATUS_OF_INSERT`。

### 清理协议（一轮）

1. **列桶。** `tryGetChildren(<表>/memo_ids)`。`ZNONODE` 就结束本轮。
2. **读桶的值和 stat。** 按 `keeper_multiread_batch_size` 分批 `tryGet`，写法照同一个线程里读 outdated 批次的那段（`OutdatedPartsQuorumThread.cpp:342-370`）。`ZNONODE` 跳过，其它错误抛出。
3. **定“现在”。** 取所有桶里最大的 `ctime` 当现在。这是官方 `clearOldBlocks` 的做法（`ReplicatedMergeTreeCleanupThread.cpp:382-383`），不读本机时钟。
4. **选过期的桶。** 条件：

   `桶.ctime + (60 + 保留期) × 1000 + 会话超时毫秒 ≤ 现在`

   - 60 秒是桶长（`MEMO_BUCKET_SECONDS`）。桶的 `ctime` 是第一次往这个桶写的时刻，不晚于桶的开始，加 60 秒只会让结束时刻偏晚，偏保守。
   - 保留期 = `max(0, shared_merge_tree_memo_ids_remove_timeout_seconds)`，默认 1800 秒。这个设置类型是 Int64，负数怎么解释官方没写，这里按 0 处理（推断）。
   - 会话超时 = `zookeeper->getSessionTimeoutMS()`，照设计稿第 1 步。
5. **关桶。** 对值是 `"open"` 的过期桶发一个 multi：

   `CheckStat(桶, 读到的 version, 读到的 czxid)` + `Set(桶, "closed", 读到的 version)`

   成功后，关闭后的版本取 `Set` 回包的 `stat.version`。失败（`ZBADVERSION`、`ZNONODE`）说明桶被别人关了、删了或重建了，本轮跳过这个桶。光用 `Set` 带版本不够：桶被删后又按同名重建时，新桶的版本也是 0，会被误关。所以要加 czxid 检查（`StorageSharedMergeTree::makeCheckStatRequest`，`StorageSharedMergeTree.h:211`）。
   值已经是 `"closed"` 的桶（上一轮或别的清理者关的），直接用本轮读到的 version 和 czxid 当“关闭实例”。
6. **分批删子节点。** `tryGetChildren(桶)`，`ZNONODE` 就跳过这个桶。每批最多 `zkutil::MULTI_BATCH_SIZE` = 100 个子节点，和 `clearOldBlocks` 用同一个常量。每批一个 multi：

   第 0 个请求 `CheckStat(桶, 关闭后的 version, czxid)`，后面每个子节点一个 `Remove(子节点, -1)`。Keeper 支持 `TRY_REMOVE` 时用 `makeRemoveRequest(path, -1, /*try_remove=*/ true)`，照 `clearOldBlocks`（:404-437）。

   用 `tryMulti` 发，按回包分 3 种情况：
   - 成功：继续下一批。
   - 第 0 个请求失败：桶已不是自己关的那个实例。停止处理这个桶。
   - 某个删除失败（没有 `TRY_REMOVE` 时会遇到 `ZNONODE`，说明别的清理者删了）：记下“本桶没删干净”，继续下一批。设计稿第 3 步要求一个删失败不挡后面的。
   - 硬件错误（结果未知）：`tryMulti` 会抛异常（核实记录 M16.1：`ZooKeeper.cpp:1022-1032`），整轮结束，下一轮从第 1 步重来。删子节点可以重复做，结果不会变。不把结果未知当成删成功。
7. **删桶。** 子节点全部删成功后，发 `CheckStat(桶, 关闭后的 version, czxid)` + `Remove(桶, 关闭后的 version)`。失败（`ZNOTEMPTY`、`ZBADVERSION`、`ZNONODE`）就留到下一轮。Keeper 不让删有子节点的节点，这本身也是一道保护。

关桶后不会再有新的子节点：任何发布都带 `CheckStat(桶, 开放时的 version)`，关桶让版本加 1，这些发布明确失败，换开放的桶重发（:887-893）。所以第 6 步列出的子节点就是这个桶的全部。

### 唯一清理者

- **角色**：分片更新 leader 在 `OutdatedPartsQuorumThread` 里执行（理由同 F3a）。
- **正确性不依赖只有一个清理者。** 最多 6 个 leader 可能同时清同一个桶，结果仍然安全：
  - 两个清理者同时关桶，只有一个 `Set` 成功。另一个下一轮读到 `"closed"`，用同一个关闭实例继续删。
  - 每批删除都先核对“关闭实例”。一个清理者删、另一个清理者也删，只会多出 `ZNONODE`，不会删到别的实例。
  - 删桶带关闭后的版本和 czxid。旧清理者不会删掉同名重建的新桶（设计稿第 4 步）。
- openai 要求“不能和 `clearOldBlocks` 简单并列为同一个 leader 回调”。这里是两个独立的块、各自 `try/catch`、各自的函数、各自的测试。只是触发它们的周期任务相同。

备选（不推荐）：在 `SharedMergeTreePartsUpdateLeader::update()` 里多记一个“我是排第一的 leader”，只让第一个 leader 清。好处是 Keeper 请求少一些。代价是在选举逻辑里加一个新状态，而正确性已经不靠它，属于比官方 RMT 更复杂的做法。

### 和“结果未知”的 INSERT 的竞态

**结论：不管什么时候清，核对都不会给出错误答案。保留期只决定“能不能给出答案”。**

逐个时刻看（`resolve_unknown_outcome` 先读 M、后读 B，:597-599）：

| 清理走到哪一步 | 核对读到的 | 核对的判定 | 对不对 |
|---|---|---|---|
| 还没关桶 | M 的真实情况；B 是同一个开放实例 | M 在 → 已提交；M 不在 → 没提交 | 对：没关桶前没有子节点被删 |
| 已关桶，还没删 M | M 在 | 已提交 | 对 |
| 已关桶，已删 M | M 不在；B 的值是 `"closed"` 或版本变了 | 报 `UNKNOWN_STATUS_OF_INSERT` | 安全：不撤销、不重发 |
| 桶已删 | M、B 都不在 | 报 `UNKNOWN_STATUS_OF_INSERT` | 安全 |
| 桶删后被同名重建 | B 的 czxid 和发布时记下的不同 | 报 `UNKNOWN_STATUS_OF_INSERT` | 安全 |

关键在先读 M、后读 B：如果读 B 时桶还是同一个开放实例，那么读 M 时一定还没关桶，也就一定没删任何子节点，所以“M 不在”是真的。这一点对两次读是否原子没有要求。

**保留期要求。** 保留期必须远大于“一个 INSERT 从发出提交 multi 到核对结束”的最长时间。这段时间受插入重试控制，上限约为：

`insert_keeper_max_retries × insert_keeper_retry_max_backoff_ms + 会话超时`

默认值是 20 × 10 秒 + 约 30 秒 ≈ 230 秒（`Settings.cpp:7807-7833`；会话超时按测试配置估，推断）。默认保留期 1800 秒，加上 60 秒桶长和会话超时，比 230 秒大 7 倍以上。保留期设得太小的后果只是：更多结果未知的 INSERT 报 `UNKNOWN_STATUS_OF_INSERT`，不会丢数据，也不会写重。

**本机时钟落后的服务器。** 它按本机时间选到一个已关闭的桶：读到值不是 `"open"`，报错交给重试（:648-653），不会往关闭的桶写。它如果选到一个已删的桶名，`createIfNotExists` 会按同名建一个新实例。新实例的 `ctime` 是新的，按第 4 步要再过保留期才会被清；核对时 czxid 不同，旧的核对不会误判。

### 改法

1. `SharedMergeTreeSink.cpp`：在 `MEMO_BUCKET_OPEN` 旁边加 `constexpr auto MEMO_BUCKET_CLOSED = "closed";`。桶的常量只在这一个文件里定义。
2. `SharedMergeTreeSink.h` / `.cpp`：加静态函数，按上面 7 步实现：

   ```cpp
   /// Closes and removes the memo buckets older than the retention (design 5.3). Returns the number of removed buckets.
   static size_t clearOldMemoIds(const zkutil::ZooKeeperPtr & zookeeper, const String & zookeeper_path,
       Int64 remove_timeout_seconds, size_t read_batch_size, LoggerPtr log);
   ```

   位置照官方：`clearOldBlocks` 是写去重的一方（清理线程类）提供的静态函数；记忆桶协议归写入方 Sink，所以放在 Sink。
3. `OutdatedPartsQuorumThread::runImpl()`：在 F3a 那个块旁边，另起一个独立的 `try/catch`：

   ```cpp
   if (storage.parts_update_leader.isLeader())
   {
       try
       {
           SharedMergeTreeSink::clearOldMemoIds(zookeeper, storage.zookeeper_path,
               (*settings)[MergeTreeSetting::shared_merge_tree_memo_ids_remove_timeout_seconds],
               storage.getContext()->getServerSettings()[ServerSetting::keeper_multiread_batch_size], log);
       }
       catch (...)
       {
           tryLogCurrentException(log, "Failed to remove old memo ids");
       }
   }
   ```

   补 `extern const MergeTreeSettingsInt64 shared_merge_tree_memo_ids_remove_timeout_seconds;`。

### 改动文件:函数

- `src/Storages/SharedMergeTree/SharedMergeTreeSink.cpp`：加常量 `MEMO_BUCKET_CLOSED`；加函数 `SharedMergeTreeSink::clearOldMemoIds`
- `src/Storages/SharedMergeTree/SharedMergeTreeSink.h`：声明 `clearOldMemoIds`
- `src/Storages/SharedMergeTree/OutdatedPartsQuorumThread.cpp:OutdatedPartsQuorumThread::runImpl`
- 选桶 `choose_memo_bucket` 和核对 `resolve_unknown_outcome` 不改。

### 测试怎么构造

表设置 `shared_merge_tree_memo_ids_remove_timeout_seconds = 5, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0`。配置里已有 `allow_zookeeper_write = 1`，可以用 `INSERT INTO system.zookeeper` 改节点。

1. **过期桶被清。** 插 3 行。记下 `memo_ids` 下的桶名 B1。等 60 + 5 + 会话超时 + 5 秒，再插 1 行（让“现在”前进）。等 5 秒。期望 `system.zookeeper` 里 B1 不在了，新桶还在。
2. **关桶后发布换桶。** 用 `INSERT INTO system.zookeeper` 把当前桶的值改成 `closed`（版本变了）。马上插 1 行。期望：这一行写成功或报“clock skew?”后重试成功（取决于是否跨到下一个 60 秒桶），不会写进已关闭的桶。查 `system.zookeeper` 确认已关闭的桶下没有新子节点。
3. **结果未知时桶被关。** 开故障点 `smt_commit_write_zk_fail_after_op`（提交成功但回包丢失）和 `smt_sleep_after_hardware_in_insert`（核对前睡 5 秒）。插 1 行。在这 5 秒里把当前桶改成 `closed`。期望：INSERT 不报“没提交后重发”导致的重复。如果 M 还在，判已提交；如果 M 已不在，报 `UNKNOWN_STATUS_OF_INSERT`。表里这一行最多 1 条。
4. **多个清理者。** 6 副本表跑第 1 条。期望没有报错日志，桶只被删一次。
5. **停清理。** `SYSTEM STOP CLEANUP` 后跑第 1 条，期望 B1 还在。

---

## F11 `readSourceParts` 遇到 `ZNONODE` 时整轮重读

### 结论

`readSourceParts` 发现列出的某条记录读到 `ZNONODE`，就返回“来源变了”。3 个调用方都 `countRetry(); continue;`，走各自已有的外层重试循环。上限用本文件已有的 `MAX_RETRIES` = 1000。用尽时报 `ABORTED`。不需要刷新内存里的虚拟分片：`readSourceParts` 本来就直接读 Keeper，重新调用它就是重读。

### 调用方，全部列出

`git grep readSourceParts` 只有 3 处：

| 命令 | 调用位置 | 调用时已经做了什么 |
|---|---|---|
| DETACH PARTITION（`dropPartitionById`，`detach = true`） | `SharedMergeTreePartitionCommands.cpp:926` | 已拿删除范围的块号锁，已等范围内的锁（:910-914） |
| REPLACE PARTITION / ATTACH PARTITION FROM（`replacePartitionFromById`） | `:1280` | 只读了 `alter_partition_version` 和结构版本，还没拿锁（:1274-1276） |
| MOVE PARTITION TO TABLE（`movePartitionToTable`） | `:1416` | 已拿删除范围的块号锁，已等范围内的锁（:1409-1412） |

DROP PARTITION（`detach = false`）、TRUNCATE、DROP/DETACH PART、ATTACH、FORGET 都不调它。DROP/DETACH PART 自己读一条记录（:1062-1069），读不到就报 `NO_SUCH_DATA_PART`，和 RMT 一样，不在本项范围。

### ① 发现 `ZNONODE` 后怎么刷新

**不刷新虚拟视图，重新调用 `readSourceParts` 就行。**

- `readSourceParts`（:446-473）用 `tryGetChildren` 列 `parts/<分区>`，再用 `tryGet` 读这些记录，全部直接问 Keeper，不用内存里的虚拟分片。
- 所以“刷新”就是下一轮重新列、重新读。不调 `updateFromKeeper(true)`，也不调 `pullVirtualParts`：那是整表一轮读，重，而且对这里的结果没有帮助。
- 命令成功后，已有的 `syncPartsAfterPartitionCommand` 会让本机跟上，不用另加。

改法：

```cpp
/// std::nullopt: a record listed in this round is gone (a merge or a mutation consumed it): the caller reads again.
std::optional<std::vector<SourcePart>> readSourceParts(...)
{
    ...
    if (zookeeper->tryGetChildren(partition_path, children) != Coordination::Error::ZOK)
        return std::vector<SourcePart>{};   /// The partition itself is not there: no source (as now).
    ...
    auto records = zookeeper->tryGet(paths);
    for (size_t i = 0; i < paths.size(); ++i)
    {
        if (records[i].error == Coordination::Error::ZNONODE)
        {
            LOG_INFO(commandsLog(), "Source part {} went away while it was read, reading the partition again", paths[i]);
            return std::nullopt;
        }
        out.push_back(...);   /// ZOK: tryGet throws on hardware errors (ZooKeeper.cpp:1022-1032, 1664-1665).
    }
    return out;
}
```

要点（回应 openai 第 11 节）：

- 只有“本轮已列出、读时不在”的记录触发重读。分区本身不存在（`tryGetChildren` 返回 `ZNONODE`）照旧当作没有来源，不当冲突。
- 硬件错误照旧抛出，不归为“来源不在”。
- 返回类型改成 `std::optional`，3 个调用方都必须处理“来源变了”，编译期就挡住某个调用方继续接受不完整列表。

调用方：

```cpp
auto sources = readSourceParts(...);
if (!sources)
{
    countRetry();
    continue;
}
```

- DETACH：`continue` 在 `if (detach)` 块里，仍然作用于外层 `for`。删除范围的锁 `range` 出作用域时由锁对象自己解锁，和现在 `commitCommand` 返回 `ZBADVERSION` 后 `continue` 的处理相同（:961-965）。
- 3 处的重读都在 `clearDeduplicationHashes` 之前（:948、:1344、:1453），重读不会先删散列。

一点语义说明：DETACH、MOVE 重读时会重新拿块号，新的块号 N 可能更大，重读期间新写入的分片也会被包进去。这和现在 `ZBADVERSION` 重试的语义一样，不是新问题。

### ② 重试上限

用本文件已有的 `MAX_RETRIES` = 1000（:87）。3 个调用方的外层循环本来就是 `for (size_t retry = 0; retry < MAX_RETRIES; ++retry)`（:905、:1271、:1402），每轮开头有 `check_interrupted()`，KILL QUERY 和关表都能打断（:391-405）。每次重读记 `SharedMergeTreePartitionOperationRetries` 事件（`countRetry`，:347-350）。不另设上限。

为什么不会一直重读：每次 `ZNONODE` 都说明有一次合并或变更真的提交了。合并让分片数变少，同一个分区里能连续提交的合并有限。1000 次足够；用尽说明分区一直在剧烈变化，报错让用户重试是合理的。

### ③ 用尽后的错误码和报错

统一用 `ABORTED`。3 个调用方用尽时现在就报 `ABORTED`（:970、:1371、:1480），只把文字改成同一句，带上新原因：

```cpp
throw Exception(ErrorCodes::ABORTED,
    "Cannot execute {}: the partition kept changing (another partition command or a merge was always in flight)", what);
```

- `ABORTED` 是本文件已有的“并发导致放弃，请重跑”的错误码（:134、:179、:378、:400 等），计划也写的是它。
- RMT 没有这个窗口，没有完全同类的错误可照。RMT 分区命令遇到并发分区命令报 `CANNOT_ASSIGN_ALTER`，但这里的原因主要是合并，不是 ALTER，所以不用它（推断：用户看到 `ABORTED` 更不容易误解）。
- 其它命令（TRUNCATE :1040、DROP PART :1114、ATTACH :825）的报错不动。

### ④ 记录被别的意图 `locked_by` 时，现在的逻辑，是否受影响

**现在：`readSourceParts` 不看 `locked_by`，被合并意图锁住的来源照样被 DETACH、MOVE、REPLACE 收进来。F11 不改这一点，也不受它影响。**

- `locked_by` 是合并意图在认领时写进来源记录的（`MergeMutateIntention.h:17-21`，带版本 `Set`）。来源记录的版本因此变了。
- 3 种时刻：
  1. 意图在列出之前加锁：读到的版本已含锁，命令 multi 里的 `CheckStat(来源, version, czxid)` 用的就是这个版本，不冲突。
  2. 意图在读之后释放（清 `locked_by`，又改一次版本，`StorageSharedMergeTree.cpp:2215-2226`）：命令 multi 的 `CheckStat` 失败，返回 `ZBADVERSION`，走已有重试。
  3. 意图在读之后提交合并（删掉来源）：命令 multi 的 `CheckStat` 失败，返回 `ZNONODE`，走已有重试。如果合并在“列出”和“读”之间提交，就是 F11 新加的重读。
- 命令先提交时：来源记录还在（命令只建删除范围，不删记录），合并之后仍可能提交，结果分片落在删除范围 `[0, N-1]` 里，被范围覆盖，不可见。数据已经 detach 或搬走，不会重复。`ReduceBlockingPartsTask` 只在 `locked_by` 为空时删记录（`ReduceBlockingPartsTask.cpp:186`、:289），等意图结束再清。
- 对照：DROP/DETACH PART 遇到 `locked_by` 报 `PART_IS_TEMPORARILY_LOCKED`（:1068-1069），照 RMT 单分片命令的做法。分区级命令 RMT 是取消范围内的合并，不报错；我们不取消，靠删除范围覆盖结果。F11 不改这部分。

### 改动文件:函数

- `src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp`：
  - `readSourceParts`（返回 `std::optional`，读到 `ZNONODE` 返回空）
  - `StorageSharedMergeTree::dropPartitionById`（:926 处理空值；:970 报错文字）
  - `StorageSharedMergeTree::replacePartitionFromById`（:1280 处理空值；:1371 报错文字）
  - `StorageSharedMergeTree::movePartitionToTable`（:1416 处理空值；:1480 报错文字）

### 测试怎么构造

不加新故障点，用并发压力加计数验证。放进 step7 测试脚本（`test/step7-partition`）。表设 `merge_selecting_sleep_ms = 100`，让后台合并很频繁。

1. **DETACH 与合并并发不丢数据。** 循环 20 次：
   1. 往分区 `p` 插 30 个单行分片，`id` 为 1～30，`sum(id)` = 465。
   2. 后台同时跑 `OPTIMIZE TABLE d.t PARTITION p`。
   3. 执行 `ALTER TABLE d.t DETACH PARTITION p`，再 `ATTACH PARTITION p`。
   4. 期望 `sum(id)` = 465。修之前偶尔小于 465（合并结果被范围盖掉、没进 `detached/`）。
2. **MOVE。** 同样构造，`MOVE PARTITION p TO TABLE d.t2`。期望 `d.t` 分区 p 为空，`d.t2` 的 `sum(id)` = 465。
3. **REPLACE / ATTACH FROM。** 源表 `d.s` 后台合并，`ALTER TABLE d.t REPLACE PARTITION p FROM d.s`。期望 `d.t` 与 `d.s` 分区 p 的 `sum(id)` 相等。
4. **确认窗口真被命中。** 跑完后查日志里 “went away while it was read” 的条数，或 `system.events` 的 `SharedMergeTreePartitionOperationRetries` 增量。条数为 0 说明没压到窗口，这一组不算通过，要加大插入数或合并频率再跑。

备选：如果压力测试一直压不到窗口，就在 `readSourceParts` 的列出和读之间加一个暂停故障点（照已有的 `smt_clone_partition_pause_before_commit` 写法）。这是我们自己加的故障点名，官方没有，加之前要用户批。

---

## 三项汇总

| 编号 | 改的文件 | 新增的东西 | 用的已有组件 |
|---|---|---|---|
| F1 | `Context.cpp`、`Context.h`（注释） | 无 | 官方 `configChanged`；关机清池的写法；表侧代号比较；重启线程 |
| F3a | `OutdatedPartsQuorumThread.*` | 一个缓存成员 | 官方 `clearOldBlocks`；`cleanup_delay_period`；`STOP CLEANUP`；`isLeader()` |
| F3b | `SharedMergeTreeSink.*`、`OutdatedPartsQuorumThread.cpp` | 函数 `clearOldMemoIds`；常量 `"closed"` | 同上；`MULTI_BATCH_SIZE`；`keeper_multiread_batch_size`；`makeCheckStatRequest` |
| F11 | `SharedMergeTreePartitionCommands.cpp` | 无 | 外层重试循环；`MAX_RETRIES`；`ABORTED`；`countRetry` |

都没有新开线程。
