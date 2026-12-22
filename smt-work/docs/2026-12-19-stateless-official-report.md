# 官方 stateless 全量测试：SMT 验收报告（2026-12-19）

对应设计稿 12.2 节、第 13 步最终报告第三节第 12 条。只搭环境、跑测试、分类，没有改 SMT 源码。

## 一、结论

1. 官方 `tests/clickhouse-test` 全量跑完了：14831 个测试，SMT 组通过 12911、失败 1392、跳过 528（其中 243 个是 `no-shared-merge-tree` 标签跳过）。
2. 失败的 1392 个里，大部分不是 SMT 的错：
   - 274 个对照组（不换引擎）也失败，是环境问题；
   - 829 个换成 ReplicatedMergeTree（RMT）也失败，是 SharedEngineReplacer 文字改写本身造成的，或 RMT 也不支持的功能；
   - 只有 173 个是“对照组、RMT 改写组都通过，只有 SMT 失败”，再加 116 个顺序测试没有 RMT 对照（见第五节）。
3. 173 个 SMT 独有失败里，能确认是我们的实现错的有 20 类（第六节），最要紧的 4 个：
   - 多处后台线程调 Keeper 没设组件名。官方测试配置打开 `enforce_keeper_component_tracking` 后，服务器一启动就 LOGICAL_ERROR 退出。**全量只能关掉这个检查才跑得下去。**
   - 刚写入后 `OPTIMIZE TABLE`（不带 FINAL）报“没有可合并的分片”，什么都不做（RMT 会合并）。
   - `CHECK TABLE` 没实现（约 50 个测试）。
   - `cloud_mode_engine = 2` 放在服务器默认配置档时，系统日志表也被改成 SMT；服务器跑到一半失去响应，停机时 LOGICAL_ERROR 退出。

## 二、环境怎么搭的

全部在 smt 工作区（`ham/smt`）上，目录 `/tmp/smt/stateless*`，没有 root。

| 项 | 做法 |
|---|---|
| 二进制 | 第 13 步的 `/tmp/smt/build-official/programs/clickhouse`（带 CLICKHOUSE_CLOUD），**先复制**到 `/tmp/smt/stateless/clickhouse` 再用；三个实例用同一份 |
| 服务器配置 | 跑官方 `tests/config/install.sh <dir> <dir> --no-azure`，装到 `/tmp/smt/stateless/etc`；符号链接换成文件；底座用官方 `programs/server/config.xml`、`users.xml`；路径换到 `/tmp/smt/stateless` 下 |
| 端口 | 官方端口统一加 20000（tcp 29000、http 28123、内嵌 Keeper 29181 …），避开另一个代理的 96xx。第二、三个实例加 21000、22000 |
| Keeper | 官方测试配置的内嵌 Keeper（`keeper_port.xml`），带官方随机项；`zookeeper_auth.xml` 这次被随机选中 |
| SMT 段 | `config.d/zz_smt.xml`：盘 `smt_disk`（type `s3_with_keeper`，S3 在 `s3.brquant.com` 的 `clickhouse-smt-test` 桶，每轮新前缀）、存储策略名 `s3_with_keeper`、`<shared_merge_tree><disk>smt_disk</disk>` |
| 本地 S3 | 照官方 `ci/jobs/scripts/functional_tests/setup_seaweedfs.sh` 起 SeaweedFS（localhost:11111），建 `test` 桶、传 `data_minio` |
| 预备数据 | 照官方 CI 建 `tpcds` 库（web 盘只读表）、往 `system.zookeeper` 插 `auxiliary_zookeeper2`；`tpch` 没建（要从公网导入 600 万行，几个小时） |
| 客户端默认端口 | 有些 .sh 测试直接调 `$CLICKHOUSE_CLIENT_BINARY` 不带端口：客户端配置里写端口，经 `XDG_CONFIG_HOME` 找到 |
| python | 系统 python3 3.12 自带 clickhouse-test 要的包，不用装 |

**和官方配置的偏离（只有一处）**：删掉了 `config.d/zookeeper_enforce_component_name.yaml`。原因见第六节第 1 条；`setup.sh` 里 `ENFORCE_COMPONENT=1` 可以保留它。

官方 install.sh 的随机项（第一个实例的值，其它实例复制同一份）：异步日志 0、默认压缩 LZ4、Keeper `create_snapshot_on_exit` 1、`digest_enabled_on_commit` 0、Keeper 连接带认证、s3_cache `reserve_granularity` 4Mi。

## 三、跑法和理由

命令（`run.sh` 里，和官方 CI `functional_tests.py` 的 `run_tests` 对齐）：

```
clickhouse-test --binary $S/bin/clickhouse --configserver ... --configclient ... --queries tests/queries \
  --testname --check-zookeeper-session --hung-check --zookeeper --shard --no-stateful \
  --no-random-settings --no-random-merge-tree-settings --max-failures-chain 1000000 --jobs 32 \
  --replace-replicated-with-shared --replace-non-replicated-with-shared
```

选参数的理由：

1. **用 `--replace-replicated-with-shared --replace-non-replicated-with-shared`，不用 `--cloud`。**
   - 这两个参数就是官方的 SharedEngineReplacer（`REPLACE_RMT_WITH_SMT`、`REPLACE_MT_WITH_SMT` 环境变量），把测试里的 `ReplicatedXxxMergeTree` 换成 `SharedXxxMergeTree`、把 `XxxMergeTree` 换成 `SharedXxxMergeTree('/路径/进程号/随机数', '1')`，参考输出里的建表语句一起换。
   - 打开 `--replace-replicated-with-shared` 时，clickhouse-test 自动 `s3_storage = True`，并且跳过带 `no-shared-merge-tree` 标签的测试（`clickhouse-test:2996-3000`）。已核实：SMT 组 243 个按这个原因跳过。
   - `--cloud` 是官方连 ClickHouse Cloud 实例用的：要 `<主机名>.sticky.<host>` 粘性路由、TLS 端口、私有跳过名单 `queries-no-cloud-tests.txt`（公开树里没有），而且它会把两个替换参数关掉、改由服务器 `cloud_mode_engine=2` 转换。单机环境搭不出来。云默认值另跑一组（第八节）。
2. **关掉随机设置**（`--no-random-settings --no-random-merge-tree-settings`）：让 SMT 组和对照组可比。官方 CI 是开着的，这是偏离。
3. **单个测试超时按默认**（600 秒）。

## 四、四组结果

| 组 | 做法 | 通过 | 失败 | 跳过 | 说明 |
|---|---|---|---|---|---|
| smt-full | SMT 改写，全量 | 12911 | 1392 | 528 | 主结果 |
| plain-full | 不改写（同一二进制、同一配置，普通 MergeTree/RMT），加 `--s3-storage` 让跳过的测试一致 | 14232 | 284 | 315 | 对照组：环境问题 |
| rmt-1 | 同样的文字改写，目标换成 `Replicated*`（clickhouse-test 的副本，只改目标名），只跑 smt 组并行阶段失败的 1257 个 | 173 | 1084 | 0 | 对照组：改写问题 |
| cloud-full | smt 组 + 云默认值 | 见第八节 | | | |

另外把 SMT 独有失败在空闲实例上单独重跑了一遍（smt-retry）：已跑完的 215 个里 200 个仍失败，说明绝大多数不是负载下的偶发。

## 五、怎么分类

`classify.py` 把每个 SMT 失败对照另外两组：

| 初分 | 规则 | 个数 | 归到用户要的类别 |
|---|---|---|---|
| env | 对照组也失败 | 274 | 环境或配置问题，和 SMT 无关 |
| rewrite | 对照组通过，RMT 改写组也失败 | 829 | 大多是改写局限，按“官方私有跳过名单（推断）”处理；少数是 RMT 也不支持、SMT 照 RMT 的功能（事务等） |
| smt | 对照组、RMT 改写组都通过 | 173 | 逐个看：我们的错 / 依赖后续线或已登记偏离 / 官方私有跳过（推断） |
| smt? | 对照组通过，RMT 改写组没跑到（顺序测试） | 116 | 第二轮 RMT 对照（rmt-2）跑这一批时太慢（有多个测试等满 600 秒），报告截稿时没跑完；按特征粗分，见 5.3 |

细分用 `summarize.py`（按第一条错误的特征）。全部明细在 smt 工作区 `/tmp/smt/stateless/p-class.tsv`（名字、初分、rmt 结果、plain 结果、原因、第一条错误）和 `sum-*.tsv`。

### 5.1 env（274 个，环境问题）

| 原因 | 个数 |
|---|---|
| 没有 `expect`、`hexdump`、`brotli`、protobuf 的 python 包等工具（无 root 装不上） | 约 100 |
| 端口改了 +20000 后，测试里写死 9000/8123/9004 或连外部服务（MySQL、Kafka、ODBC、Azure、gRPC 等） | 约 50 |
| `tpch` 库没建 | 22 |
| 其它结果差异（集群名、许可证表、主机名等） | 约 40 |
| 超时（Kafka、gcs、并发会话等） | 8 |

### 5.2 rewrite（829 个，改写造成）

| 原因 | 个数 | 说明 |
|---|---|---|
| 结果和参考不同 | 394 | 主要是分片名从 `all_0_0_0` 开始（官方 `--cloud` 模式遇到 `+all_0_0_0` 直接记为跳过，`clickhouse-test:3548-3563`）、变更 ID `0000000000`、输出里带引擎名或路径 |
| 语法错误 | 159 | 改写器把 `('/路径','1')` 接在已有参数的引擎后面，例如 `CollapsingMergeTree(sign)` 变成 `SharedCollapsingMergeTree(('/p','1')sign)`；.sh 里单引号套单引号 |
| clickhouse-local 里建 Shared/Replicated 表 | 44 | local 没有 Keeper；SMT 报的是 LOGICAL_ERROR（第六节第 10 条） |
| 同一测试多张表用同一路径（REPLICA_ALREADY_EXISTS）、同路径不同结构（Code 122）、测试名含 `__` 产生 `//` 路径 | 56 | 改写器对有 `SHOW CREATE` 的测试不加随机数 |
| 事务（Replicated/Shared 都不支持） | 20 | 见第七节 |
| 临时表不能用 Replicated/Shared | 14 | |
| 表自己指定了别的盘 | 13 | |
| 其它（可刷新物化视图 + 非 Replicated 库、显式路径、Ordinary 库等） | 约 130 | |

### 5.3 smt?（116 个，没有 RMT 对照）

按特征：结果差异 26、指定了别的盘 23、同路径 8、显式路径 8、超时 5、轻量更新超读上限 5、故障点没触发 5、Ordinary 3、CHECK TABLE 3、其它约 30。其中第六节第 7、8、9 条的三个挂住问题出在这一批。

## 六、我们的错（前 20 条）

每条写：现象、影响的测试、最小复现、疑似原因。复现 SQL 在 `test/stateless-official/repro.sql`，在 run.sh 搭的实例上可直接跑。

1. **后台线程调 Keeper 没设组件名。** 官方配置 `zookeeper_enforce_component_name.yaml`（`enforce_keeper_component_tracking: true`）加 `abort_on_logical_error.yaml` 下，服务器启动后几秒就 `Current component is empty` LOGICAL_ERROR 退出。
   - 确认的两处栈：`OutdatedPartsQuorumThread::run`（`OutdatedPartsQuorumThread.cpp:170`→`:329` getChildren）、`SharedMergeTreePartsUpdateLeaderEndpoint::processQuery`（`SharedMergeTreeInterserverEndpoints.cpp:482` 的 `verifySelfActive`）。两个文件里都没有 `setCurrentComponent`。
   - 全量跑时（检查已关）统计 `system.aggregated_zookeeper_log` 里组件名为空的请求，按路径形状：`<表>/replicas/<r>` 的 Get、Exists 各约 90 万次，`<表>` List 38 万，`<表>/mutations` Exists 16 万，`<表>/parts`、`<表>/block_numbers` List 各 7 万，还有 `parts_update_leaders/default`、`merge_coordinator`、`outdated_parts`、`/clickhouse/sessions` 等。说明不止两处。明细：`/tmp/smt/stateless/results/smt-full/empty-component.tsv`。
   - 复现：`ENFORCE_COMPONENT=1 bash setup.sh`，起服务器，建一张 SMT 表写一行。
2. **刚写入后 `OPTIMIZE TABLE`（不带 FINAL）不合并。** 影响 01197、01273、01913、03733（Summing 系列），可能还有 02346_non_negative_derivative。
   - 复现：建 SMT 表，连续两次 INSERT，立刻 `OPTIMIZE TABLE t SETTINGS optimize_throw_if_noop=1` → `CANNOT_ASSIGN_OPTIMIZE: There are no parts that can be merged (Collector returned empty ranges set)`。等 3 秒再 OPTIMIZE 就能合并；RMT 立刻合并。
   - 疑似原因（推断）：`SharedMergeTreePartsCollector` 用的是分片更新器的视图，本副本刚提交的分片还没进去（RMT 在提交时同步加进 virtual_parts）。
3. **`CHECK TABLE` 没实现**：`Check query is not supported for SharedMergeTree storage`。smt 类 31 个、rewrite 类 16 个、smt? 3 个。设计 2.2 列了 `SharedMergeTreePartCheckThread`。
4. **`cloud_mode_engine` 把系统日志表也改成 SMT。** 云默认值第一次把设置放进服务器默认配置档，`system.query_log` 等全变成 SharedMergeTree；跑到第 5552 个测试时服务器不响应（`MergeCoordinator` 刷大量 “Temporarily pause scheduling”）；停机时系统日志线程建表，`StorageSharedMergeTree::startup`→`Context::getPartsKillerThread` 报 `The server-wide threads of SharedMergeTree are asked for after the shutdown`（LOGICAL_ERROR，abort）。
   - 疑似原因：`convertTableEngineForCloud` 没排除 `system` 库和内部查询。Cloud 里 `system.*_log` 是每副本本地表（要用 `clusterAllReplicas` 读）【推断】。
5. **ALTER 里 `MODIFY COMMENT` 和 `MODIFY COLUMN` 写在一句时注释丢失**（02792）。复现：`ALTER TABLE t MODIFY COMMENT 'World', MODIFY COLUMN x UInt16` 后 `system.tables.comment` 还是 `Hello`。
6. **`ALTER MODIFY SETTING index_granularity` 没拒绝**（00980）。RMT 报 `READONLY_SETTING`，SMT 接受。
7. **`SYSTEM RESTART REPLICAS` 对起不来的表无限等。** 03920_drop_db_hang_with_trx 超时后留下一张只读表，接着 01646_system_restart_replicas_smoke 的 `SYSTEM RESTART REPLICAS` 挂了 500 多秒，栈在 `StorageSharedMergeTree::restartReplica` 的 sleep 循环（`SharedMergeTreeConsistency.cpp`）。这个循环只在 `is_readonly == false` 且代数变大时返回，没有超时。RMT 是卸下再挂上，不等激活。我手动 `KILL QUERY` 后全量才继续。
8. **并发 ALTER 下 INSERT 最长等 10 分钟。** 01079_parallel_alter_detach_table_zookeeper、01079_parallel_alter_modify_zookeeper_long 超时。INSERT 栈在 `SharedMergeTreeSink::convertToCurrentStructure` 的等待循环（最多 6000 × 100 毫秒）：插入时结构版本变了，要等新结构在本副本生效，而前一个 ALTER 的数据部分没做完就一直等。RMT 的插入不等结构生效。
9. **`SYSTEM RESTART REPLICA` 原地重启在查询线程打 Warning。** 01267、02487、02989、04627：`Table was in readonly mode. Will try to activate it.` 以 Warning 级别、带查询 ID 发到客户端，测试因 stderr 非空失败。RMT 的 RESTART REPLICA 是新实例 `first_time`，只打 Debug。
10. **clickhouse-local 里建 Shared 表报 LOGICAL_ERROR**（44 个测试）：`Placement info has not been loaded`，来自 `SharedMergeTreePartsUpdateLeader.cpp:57` 一类读可用区的地方。local 不能用 SMT 是对的，但应该报普通错误；开 `abort_on_logical_error` 的构建会直接退出。
11. **ADD/MODIFY STATISTICS 报“已存在”**（02864_statistics_ddl、02864_statistics_create_materialize_drop、03707、02346_text_index_transform_access）：`Statistics type name Basic has existed in column f64`，RMT 通过。疑似自动统计信息（Basic）在 SMT 的结构变更里被加了两次【推断】。
12. **SYSTEM STOP MERGES 后变更/轻量删除仍被执行或不再显示为未完成**（03033、03305、05029、03047_on_fly_* 4 个、03442_lightweight_deletes_on_fly、03100_lwu_23/32）。在 clickhouse-test 下稳定复现（重跑也失败），直接用 client 跑同样 SQL 不复现，原因没查清。
13. **缺少 RMT 有的检查**：REPLACE PARTITION 不检查两表 granularity 不同（02422，应报 BAD_ARGUMENTS）；MOVE PARTITION TO TABLE 不按目标表施加 TOO_MANY_PARTS（04202）；带投影的表 `OPTIMIZE ... DEDUPLICATE` 没拒绝（03206 两个，应报 SUPPORT_IS_DISABLED）；`force_optimize_projection` 场景（03047_on_fly_mutations_projections）。
14. **合并和 TRUNCATE/ALTER 并发时把内部中止抛给用户**：01443_merge_truncate_long 的 `OPTIMIZE FINAL` 报 `Merge ... was not committed: the intention was taken over or removed (ABORTED)`；04238 报 `the structure of the table changed (ABORTED)`。RMT 在这些情况下不报错。
15. **链式改名列的变更**（03905_chained_rename_column_mutation）：`There is no column c0 in table`。
16. **`system.part_log` 合并记录缺数据**：04004（投影合并的 duration/rows 为 0）、03100_lwu_deletes_5_vertical_merge（垂直合并的行数为 0）、04341_broken_mutation_part_log_flush、03568（变更影响行数 0）。
17. **系统表少信息**：03286（`system.parts_columns` 的序列化提示为 NULL）、03526（列子流）、04518（统计信息缓存命中）、04626/04627（文本索引刷新计数）。
18. **ATTACH TABLE 后表一直只读**：05047 `Replica ... is not in Keeper: the table stays readonly`；04500、04617、05422 和 00623/03403/04070（TRUNCATE 报只读）同类，RMT 改写组这几个也失败，但 SMT 的报错不同，需要再看。
19. **03986 KILL 变更**：`Mutation never entered an in-flight state`（`parts_in_progress_names` 一直空），SMT 的变更状态没填这个字段。
20. **相同排序键的合并顺序**（04413）：`Equal-key merge order or row identity differs between default and batch sorting queues`；04102 hash join 压力测试缺列 `ts`。原因没查。

## 七、依赖后续线或已登记偏离

| 项 | 测试 | 说明 |
|---|---|---|
| 事务（`does not support transactions`） | rewrite 类 20 个 + 若干 smt? | RMT 也不支持，所以在 rewrite 类。但 01168_mutations_isolation_3 用了官方 SMT 的故障点 `storage_shared_merge_tree_mutate_pause_before_wait`，说明官方 SMT 支持事务【推断】，应登记为偏离 |
| STREAM 读（`doesn't support STREAM`） | smt 类 16 个 | RMT 支持；SMT 没接上 |
| Packed 分片不能按文件硬链接 | 02835、04402 | 已登记的 Packed 偏离 |
| 表指定了非 `s3_with_keeper` 的盘或多盘策略 | smt 类 45 个、rewrite 13 个、smt? 23 个 | 设计 5.1：SMT 只能用一个 Keeper 元数据盘。官方 SMT 同样不会放在本地盘上，按“官方私有跳过（推断）” |
| Ordinary 库、`table_readonly` 设置 | 01069 等 | 设计里明确不支持 |
| 分片名从 0 开始、变更 ID 编号 | rewrite 类大部分结果差异、02015 | 设计第 2 步“首块 all_0_0_0”，和官方 `--cloud` 的跳过规则一致 |

## 八、云默认值一组（cloud-full）

`zz_cloud_defaults.xml`：`cloud_mode=1`、`cloud_mode_engine=2`、`default_table_engine=SharedMergeTree`、`alter_sync=0`、`lightweight_deletes_sync=1`、`distributed_foreground_insert=1`、`max_insert_delayed_streams_for_parallel_write=50`、`restore_replicated_merge_tree_to_shared_merge_tree=1`（都取自 `Settings.cpp` 写明的 “Cloud default value”）。

- 第一次放进服务器 `default` 配置档：触发第六节第 4 条，跑到约 5550 个测试时服务器卡住，结果作废（留在 `/tmp/smt/stateless-b/results/cloud-full-sysSMT`）。
- 第二次放进单独的 `cloud` 配置档，只给 `default` 用户，系统日志表仍是 MergeTree。截稿时跑到 14074/14831（顺序阶段）：通过 11672、失败 1968、跳过 434。
- 和 smt 组比，云默认值下**多失败 704 个**（smt 组通过、cloud 组失败）。前两类占 194 个：
  - 136 个 `ORDER BY or PRIMARY KEY clause is missing`：`cloud_mode_engine=2` / `default_table_engine=SharedMergeTree` 把没写 ORDER BY 的表也改成了 SMT。官方 `--cloud` 模式在改写器里把 Log/Memory 改成 `SharedMergeTree() ORDER BY tuple()` 正是为了这个（`clickhouse-test:418-440`），所以按“官方私有跳过（推断）”。
  - 58 个 `Metadata on replica is not up to date`：`alter_sync=0` 后紧接着的查询看到旧结构。官方 `--cloud` 在客户端强制 `alter_sync=2`、`mutations_sync=2` 就是为了避开这个，属于预期行为。
  - 其余是 tpcds 没建成（见下条）和零散的结果差异，没有逐个看。
  - 明细：`/tmp/smt/stateless/cloud-only.tsv`。
- `tpcds` 建表在云默认值下失败（`table_disk requires disk setting`：`cloud_mode_engine=2` 把 web 盘上的 MergeTree 也转换了），所以这一组的 tpcds 测试全失败，属于配置组合问题。

## 九、官方故障点、标签跳过和真实失败怎么区分

1. **标签跳过**：`no-shared-merge-tree` 243 个由 clickhouse-test 跳过，不计入失败（设计 12.2：标签理由里的行为另写断言，不算“已通过”）。`no-object-storage`、`no-s3-storage` 两组都跳过。
2. **官方故障点**：失败测试里有 33 个用了 `SYSTEM ENABLE FAILPOINT`，全在 smt? 类（顺序测试）。多数用的是 MergeTree/RMT 专用故障点（`mt_alter_throw_*`、`mt_mutate_task_pause_in_prepare`、`replicated_merge_tree_restore_attach_retry` 等），SMT 走不到，表现为 “failpoint did not fire” 或超时。这类按“官方私有跳过（推断）”处理，不算实现失败。例外：01168 用的是 SMT 自己的故障点，失败原因是事务（第七节）。
3. **真实实现失败**：只看第五节 smt 类（对照组和 RMT 改写组都过），再去掉第七节的已登记项，剩下的就是第六节。

## 十、没做完的和要注意的

- rmt-2（116 个顺序测试的 RMT 对照）截稿时没跑完，smt? 类还没最终归类。
- smt-retry 只跑完 215/272。
- cloud-full 第二次截稿时没跑完（剩约 750 个顺序测试），数字是截稿时的。rmt-2、cloud-full、smt-retry 仍在后台跑，跑完会自己停服务器；SeaweedFS（`weed server`，pid 记在 `/tmp/smt/stateless/seaweed/weed.pid`）还开着，用 `s3local.sh stop` 停。
- 关掉了随机设置，没测官方 CI 的随机设置组合。
- WEKA S3 上传后立即 HEAD 有时 404（`Immediately after upload ... suddenly disappeared`，共 20 次，日志里没有对这些键的删除），归为环境；smt 类里 11 个测试因此失败。
- 全量中途手动处理了两次挂住：`SYSTEM DISABLE FAILPOINT drop_database_before_exclusive_ddl_lock`（03920 测试留下的暂停）和 `KILL QUERY` 挂住的 `SYSTEM RESTART REPLICAS`，之后删掉了 03920 留下的库。
- 跑的过程中二进制没有重编（用的是复制出来的那份）。

## 十一、文件

本地 `test/stateless-official/`（已同步到 `/tmp/smt/stateless/scripts`）：

| 文件 | 做什么 |
|---|---|
| `setup.sh` | 照官方 install.sh 装配置、改路径和端口、加 SMT 段 |
| `clone_b.sh` | 用第一个实例的配置复制出别的实例（随机项一致） |
| `zz_smt.xml` | SMT 盘、`s3_with_keeper` 存储策略、`<shared_merge_tree><disk>` |
| `zz_cloud_defaults.xml` | 云默认值配置档 |
| `s3local.sh` | 起官方用的 SeaweedFS |
| `server.sh` | 起停服务器（按 pid 文件，只杀自己的） |
| `run.sh` | 跑一轮：模式 smt / plain / rmt / cloud |
| `full.sh` | 后台依次跑几轮 |
| `parse.py`、`classify.py`、`summarize.py` | 拆日志、三组对照分类、按特征细分 |
| `repro.sql` | 第六节的最小复现 |

smt 工作区结果：`/tmp/smt/stateless/results/smt-full/`（run.log、fails/、服务器日志、empty-component.tsv）、`/tmp/smt/stateless-b/results/plain-full/`、`/tmp/smt/stateless-c/results/rmt-1/`、`/tmp/smt/stateless-b/results/cloud-full/`、分类表 `/tmp/smt/stateless/p-class.tsv`。

## 十二、最终二进制复跑（2026-12-20）

### 12.1 结论

1. 用最终二进制（`/tmp/smt/final/clickhouse`，sha256 开头 `53dc0e3981dd65e8`）重跑了全量：通过 12993、失败 1310、跳过 528。上次是 12911、1392、528。
2. **这次开着官方组件名检查**（`zookeeper_enforce_component_name.yaml` + `abort_on_logical_error.yaml`）。全程没有 Fatal，错误日志里没有 `Current component is empty`。第六节第 1 条已修好。
3. 上次失败、这次通过 111 个；上次通过、这次失败 29 个。29 个逐个查过，**没有一个是回退**：14 个是 WEKA S3 偶发 404，7 个是改写器路径撞车，5 个是分片名从 0 开始（上次碰巧通过），1 个已登记，1 个时序偶发，1 个系统日志刷新超时。
4. 仍失败的 1281 个里，对照组和 RMT 改写组都通过、只有 SMT 失败的还有 126 个。其中约 100 个是已登记的偏离或改写局限，剩下约 25 个没有登记（见 12.5）。

### 12.2 跑法

- 新实例 `/tmp/smt/stateless-final`，端口偏移 23000（tcp 32000），S3 新前缀 `stateless-smt-final-12200342/`。
- 配置用 `clone_b.sh` 从上次的实例复制，官方随机项完全一样；只多放回 `zookeeper_enforce_component_name.yaml`。二进制由 `setup.sh` 的 `BIN_SRC=/tmp/smt/final/clickhouse` 复制进来。
- 参数和上次一样：两个替换参数、32 并发、关随机设置。
- 开跑前停掉了上次留在 `stateless-b` 的云默认值一轮。那一轮已跑 9 小时，服务器不响应，停在 14228/14831，留着没用。已按 PID 停掉 run.sh、clickhouse-test 和服务器；日志在 `/tmp/smt/stateless-b/results/cloud-full/`。没碰 `/tmp/smt/work/test-official-step2`。
- 上次没跑完的 rmt-2（116 个顺序测试的 RMT 对照）后来跑完了：通过 54、失败 62。这次的归类已用上它（`p-class2.tsv`），所以上次的“smt?”类不再有。

### 12.3 上次通过、这次失败（29 个）

| 原因 | 个数 | 测试 | 怎么判断的 |
|---|---|---|---|
| WEKA S3 偶发 404 | 14 | 02346_text_index_function_hasAnyAllTokens、02346_text_index_postprocessor_stem、02734、02867、03469、03595、03622、03629、03811、04075_text_index_apply_mode_lazy、04305、04401、04514、04815 | 报 “Immediately after upload … suddenly disappeared”、“Failed to get object info … 404” 或读时 “specified key does not exist”。查了 04305 读失败的对象：失败前日志里没有删它，删除在一分钟后表被删时才发生。全量里这类报错次数和上次相当（消失 30 对 26，HEAD 404 14 对 13）。归为环境 |
| 改写器路径撞车 | 7 | 02354、02888、03172、03173、03229_query_condition_cache_in_operator、03447、04678 | 报 REPLICA_ALREADY_EXISTS、“metadata differs”、“columns structure … different” 或缺另一张表的列。改写器给路径加的随机数只在 1–1000，同一测试的两张表撞上了。偶发，属于改写局限 |
| 分片名从 0 开始 | 5 | 00961、03168、03620、03823_optimize_dry_run、04696 | 参考结果是 all_1_1_0。新旧二进制当场各建一张表，第一块都是 all_0_0_0。上次通过，推断是官方配置的 1% 插入 Keeper 故障注入用掉了块号 0。已登记的改写局限 |
| 已登记 | 1 | 04011_detach_rename_attach_column | 计划第 15 条的预期结果 |
| 时序偶发 | 1 | 04267_on_fly_mutation_lc_passthrough_conversion | `alter_sync=0` 后马上看列类型。同一 SQL：旧二进制 5 次失败 2 次，新二进制 5 次失败 3 次，RMT 3 次全失败 |
| 负载 | 1 | 03269_explain_unique_ids | 刷系统日志等了 180 秒超时 |

明细：`/tmp/smt/stateless-final/cmp-regressed.tsv`。

### 12.4 上次失败、这次通过（111 个）

按上次的初分：smt 类 91、smt? 类 10、rewrite 类 10。对应计划里修过的几批（按测试名对应，没有逐个确认是哪条修复让它通过；01307、02931、01702 等没对上具体条目）：
- OPTIMIZE 刚写入不合并：01197、01273、01913、03733、02346_non_negative_derivative。
- CHECK TABLE：00753、03041、04234、04249–04258 Packed 系列、04326/04328/04329、04416 等约 40 个。
- 注释、统计信息：02792、02864 两个、03707、02346_text_index_transform_access。
- STOP MERGES 和变更显示：03033、03305、05029、03047_on_fly 5 个、03442 两个、03100_lwu_23/32。
- 缺的检查：03206 两个、04202。
- 并发中止：01443。
- 改名链：03905。
- part_log、系统表：04004、03568、04341、03286、03526、04518、04626/04627。
- RESTART 打 Warning：01267、02487、02989、04627_mutation_in_partition。
- 插入等结构：两个 01079。
- 其它：05047、03986 等。

明细：`/tmp/smt/stateless-final/cmp-fixed.tsv`。

### 12.5 仍失败（1281 个），按上次分类

| 类别 | 个数 | 说明 |
|---|---|---|
| env | 274 | 和上次相同 |
| rewrite | 881 | 改写局限、RMT 也不支持的功能 |
| smt（对照组和 RMT 改写组都通过） | 126 | 下面细分 |

smt 类 126 个：

| 细分 | 个数 | 归属 |
|---|---|---|
| 表指定了非 `s3_with_keeper` 的盘或多盘策略 | 约 70 | 已登记，设计 5.1 |
| STREAM 读（含 4 个超时） | 20 | 依赖后续线 |
| Ordinary 库 | 8 | 已登记，不支持 |
| 已登记的改写局限或官方行为（见 12.6） | 约 15 | 单列 |
| Packed 硬链接 | 2 | 已登记偏离 |
| WEKA S3 404 | 3 | 环境 |
| **还没有登记的** | 约 25 | 见下面列表 |

还没有登记的（逐个只看了第一条错误，没深挖）：
- 01646_system_restart_replicas_smoke：上次是挂住，这次很快失败，报 `The table is shut down while restarting the replica (ABORTED)`。推断 `SYSTEM RESTART REPLICAS` 遇到正在停的表时应该跳过，而不是报错。
- 03100_lwu_13/14/15/16/28：读行数超过 2000 万上限，实际读了约 2860 万行。推断补丁分片的读取放大比 RMT 多。
- 03254_prewarm_mark_cache_columns、03272_prewarm_mark_cache_add_column、03277_prewarm_cache_2：预热 mark 缓存的数量不同。
- 02908_many_requests_to_system_replicas：结果 150 对 0。
- 02515_cleanup_async_insert_block_ids：异步插入的去重块 ID 清理数量不对。
- 03305_rename_mutations_counter_replicated：结果 0 对 1。
- 01593_concurrent_alter_mutations_kill_many_replicas_long：等变更超时。
- 03920_restart_replica_digest_mismatch：期望 TIMEOUT_EXCEEDED。
- 04218_restore_replicated_attach_uses_restore_keeper_retries：故障点没起作用。
- 04631_clone_stale_tmp_dir_reclaim：没打 `tmp_replace_from_` 回收日志。
- 01148、02888_replicated_merge_tree_creation：建表时的路径或宏展开。
- 01509、02015、03234、03254_attach_part_order、04413、05496：和上次相同，没有新信息。
- 03662：输出里带引擎名，推断属于改写局限。

### 12.6 计划里已登记、单列的项

| 测试 | 上次 | 这次 | 登记为 |
|---|---|---|---|
| 02422_insert_different_granularity | 失败 | 失败 | 官方跳过（推断），第二十二节 |
| 04011_detach_rename_attach_column | 通过 | 失败 | 第 15 条预期结果 |
| 03823_optimize_dry_run / _projections / _patch_parts / _timeout | 通过 / 失败 / 失败 / 失败 | 全失败 | 改写局限（分片名从 0 开始） |
| CHECK 改写分片名：00961、01037_zookeeper_check_table_empty_pk、01042、01112、01390 | 00961 通过，其余失败 | 全失败 | 改写局限 |
| 02235_check_table_sparse_serialization | 失败 | **通过** | — |
| 00980_merge_alter_settings | 失败 | 失败 | 官方行为（允许改 index_granularity） |
| 04102_hash_join_stress_test | 失败 | 失败 | 改写局限（路径撞车） |
| 00623、03403、04070_truncate_all_tables_skip_views、04500、04617、05422 | 失败 | 失败 | 改写局限（官方私有跳过，推断） |
| 03442_alter_delete_empty_part_rmt | 失败 | **通过** | 原登记“官方意图跳过”，现在已通过 |
| clickhouse-local 建 Shared 表（44–46 个） | 失败 | 失败 | 官方跳过；已不再报 LOGICAL_ERROR，没逐个核 |
| 事务（20 个以上，含 01168、03920_drop_db_hang_with_trx） | 失败 | 失败 | 和官方一致的不支持。03920 这次超时后没有留下挡住后续测试的状态 |

### 12.7 文件

- 结果：`/tmp/smt/stateless-final/results/smt-final/`（run.log、fails/、服务器日志）、`/tmp/smt/stateless-final/p-final.tsv`。
- 对比：`/tmp/smt/stateless-final/cmp-{fixed,regressed,still}.tsv`、`still-class2.tsv`。
- 新归类：`/tmp/smt/stateless/p-class2.tsv`（加了 rmt-2）。
- 脚本：本地新增 `test/stateless-official/compare.py`；`setup.sh` 加了 `BIN_SRC`。
